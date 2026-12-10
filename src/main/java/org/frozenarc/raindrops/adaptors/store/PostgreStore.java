/*
 * Copyright 2026 Manan V. Panchal
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.frozenarc.raindrops.adaptors.store;


import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.store.*;

import javax.sql.DataSource;
import java.sql.*;
import java.time.Instant;
import java.util.*;

/**
 * Author: manan
 * rd_emitter_event keeps every event this module emitted, once per event id; an event id already stored for another
 * correlation id or event name is rejected. A module that never emits leaves it empty.
 * <p>
 * rd_processor_status is the lock row per (correlation id, processor) (SELECT ... FOR UPDATE):
 * PENDING while events arrive, RUNNING once the last one arrived, COMPLETED when `on` succeeded.
 * <p>
 * rd_processor_event keeps every event a group received, with its payload and headers, one per event name,
 * so redeliveries and re-emitted events are ignored. It does not depend on rd_emitter_event, so receivers need
 * neither a shared database nor the emitter's tables.
 * <p>
 * saveReceived returns all events of the group only to the delivery that adds the last expected event;
 * earlier events, duplicates and groups that are no longer PENDING get an empty list.
 */
public class PostgreStore implements EventStore {

    private static final List<String> SCHEMA = List.of(
            """
            CREATE TABLE IF NOT EXISTS rd_emitter_event (
                event_id        VARCHAR(64)  NOT NULL,
                correlation_id  VARCHAR(255) NOT NULL,
                event_name      VARCHAR(255) NOT NULL,
                cause_event_ids JSONB        NOT NULL,
                emitted_by      VARCHAR(255),
                emitted_at      TIMESTAMPTZ  NOT NULL,
                headers         JSONB        NOT NULL DEFAULT '{}'::jsonb,
                payload         BYTEA        NOT NULL,
                stored_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
                sent_at         TIMESTAMPTZ,
                PRIMARY KEY (event_id)
            )
            """,
            // tables created by earlier versions: their events were all sent
            """
            ALTER TABLE rd_emitter_event ADD COLUMN IF NOT EXISTS headers JSONB NOT NULL DEFAULT '{}'::jsonb
            """,
            """
            ALTER TABLE rd_emitter_event ADD COLUMN IF NOT EXISTS sent_at TIMESTAMPTZ DEFAULT now()
            """,
            """
            ALTER TABLE rd_emitter_event ALTER COLUMN sent_at DROP DEFAULT
            """,
            """
            CREATE INDEX IF NOT EXISTS rd_emitter_event_correlation_idx ON rd_emitter_event (correlation_id)
            """,
            """
            CREATE INDEX IF NOT EXISTS rd_emitter_event_unsent_idx ON rd_emitter_event (stored_at) WHERE sent_at IS NULL
            """,
            """
            CREATE TABLE IF NOT EXISTS rd_processor_status (
                correlation_id VARCHAR(255) NOT NULL,
                processor_name VARCHAR(255) NOT NULL,
                expected_count BIGINT       NOT NULL,
                received_count BIGINT       NOT NULL DEFAULT 0,
                status         VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
                created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
                updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
                PRIMARY KEY (correlation_id, processor_name)
            )
            """,
            """
            CREATE INDEX IF NOT EXISTS rd_processor_status_status_idx ON rd_processor_status (status, updated_at)
            """,
            """
            CREATE TABLE IF NOT EXISTS rd_processor_event (
                correlation_id  VARCHAR(255) NOT NULL,
                processor_name  VARCHAR(255) NOT NULL,
                event_name      VARCHAR(255) NOT NULL,
                event_id        VARCHAR(64)  NOT NULL,
                cause_event_ids JSONB        NOT NULL,
                emitted_by      VARCHAR(255),
                emitted_at      TIMESTAMPTZ  NOT NULL,
                headers         JSONB        NOT NULL DEFAULT '{}'::jsonb,
                payload         BYTEA        NOT NULL,
                received_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
                PRIMARY KEY (correlation_id, processor_name, event_name)
            )
            """,
            """
            ALTER TABLE rd_processor_event ADD COLUMN IF NOT EXISTS headers JSONB NOT NULL DEFAULT '{}'::jsonb
            """,
            """
            CREATE INDEX IF NOT EXISTS rd_processor_event_event_idx ON rd_processor_event (event_id)
            """);

    private static final String PENDING = "PENDING";
    private static final String RUNNING = "RUNNING";

    private static final String INSERT_EMITTED = """
                                                 INSERT INTO rd_emitter_event (event_id, correlation_id, event_name, cause_event_ids,
                                                                               emitted_by, emitted_at, headers, payload)
                                                 VALUES (?, ?, ?, ?::jsonb, ?, ?::timestamptz, ?::jsonb, ?)
                                                 ON CONFLICT (event_id) DO NOTHING
                                                 """;

    private static final String SELECT_EMITTED_IDENTITY = """
                                                          SELECT correlation_id, event_name
                                                            FROM rd_emitter_event
                                                           WHERE event_id = ?
                                                          """;

    private static final String MARK_SENT = """
                                            UPDATE rd_emitter_event
                                               SET sent_at = now()
                                             WHERE event_id = ? AND sent_at IS NULL
                                            """;

    private static final String SELECT_UNSENT = """
                                                SELECT event_id, event_name, correlation_id, NULL, emitted_by, emitted_at, headers, payload
                                                  FROM rd_emitter_event
                                                 WHERE sent_at IS NULL AND stored_at < ?
                                                 ORDER BY stored_at
                                                 LIMIT ?
                                                """;

    private static final String INSERT_STATUS = """
                                                INSERT INTO rd_processor_status (correlation_id, processor_name, expected_count)
                                                VALUES (?, ?, ?)
                                                ON CONFLICT (correlation_id, processor_name) DO NOTHING
                                                """;

    private static final String LOCK_STATUS = """
                                              SELECT status
                                                FROM rd_processor_status
                                               WHERE correlation_id = ? AND processor_name = ?
                                                 FOR UPDATE
                                              """;

    private static final String INSERT_PROCESSOR_EVENT = """
                                                         INSERT INTO rd_processor_event (correlation_id, processor_name, event_name, event_id, cause_event_ids,
                                                                                         emitted_by, emitted_at, headers, payload)
                                                         VALUES (?, ?, ?, ?, ?::jsonb, ?, ?::timestamptz, ?::jsonb, ?)
                                                         ON CONFLICT (correlation_id, processor_name, event_name) DO NOTHING
                                                         """;

    private static final String INCREMENT_RECEIVED = """
                                                     UPDATE rd_processor_status
                                                        SET received_count = received_count + 1,
                                                            status         = CASE WHEN received_count + 1 = expected_count THEN 'RUNNING' ELSE status END,
                                                            updated_at     = now()
                                                      WHERE correlation_id = ? AND processor_name = ?
                                                     RETURNING status
                                                     """;

    private static final String SELECT_GROUP_EVENTS = """
                                                      SELECT event_id, event_name, correlation_id, processor_name, emitted_by, emitted_at, headers, payload
                                                        FROM rd_processor_event
                                                       WHERE correlation_id = ? AND processor_name = ?
                                                       ORDER BY received_at
                                                      """;

    private static final String SELECT_RUNNING = """
                                                 SELECT 1
                                                   FROM rd_processor_status
                                                  WHERE correlation_id = ? AND processor_name = ?
                                                    AND status = 'RUNNING'
                                                 """;

    private static final String MARK_FINISHED = """
                                                UPDATE rd_processor_status
                                                   SET status     = ?,
                                                       updated_at = now()
                                                 WHERE correlation_id = ? AND processor_name = ?
                                                   AND status = 'RUNNING'
                                                """;

    private static final TypeReference<Map<String, Object>> HEADERS_TYPE = new TypeReference<>() {
    };

    private final DataSource dataSource;
    private final ObjectMapper mapper;

    public PostgreStore(DataSource dataSource, ObjectMapper mapper) {
        this.dataSource = dataSource;
        this.mapper = mapper;
    }

    public void createSchema() throws StoreException {
        inTransaction(conn -> {
            try (Statement stmt = conn.createStatement()) {
                for (String ddl : SCHEMA) {
                    stmt.execute(ddl);
                }
            }
            return null;
        });
    }

    @Override
    public boolean saveSending(Storable event) throws StoreException {
        return inTransaction(conn -> insertEmitted(conn, event));
    }

    @Override
    public List<Storable> saveReceived(Storable event, long expectedEventCount) throws StoreException {
        String correlationId = event.correlationId();
        String processorName = event.processorName();
        return inTransaction(conn -> {
            update(conn, INSERT_STATUS, correlationId, processorName, expectedEventCount);
            if (!PENDING.equals(lockStatus(conn, correlationId, processorName))
                || update(conn, INSERT_PROCESSOR_EVENT, correlationId, processorName, event.eventName(), event.eventId(),
                          causeEventIdsJson(event), event.emittedBy(), event.emittedAt(),
                          mapper.writeValueAsString(event.headers()), event.event()) == 0) {
                return List.of();
            }
            return RUNNING.equals(incrementReceived(conn, correlationId, processorName))
                   ? selectEvents(conn, SELECT_GROUP_EVENTS, correlationId, processorName)
                   : List.of();
        });
    }

    @Override
    public boolean markFinished(String correlationId, String processorName, List<Storable> events, FinalStatus status) throws StoreException {
        return inTransaction(conn -> {
            if (update(conn, MARK_FINISHED, status.name(), correlationId, processorName) != 1) {
                return false;
            }
            for (Storable event : events) {
                insertEmitted(conn, event);
            }
            return true;
        });
    }

    @Override
    public List<Storable> findUnfinished(String correlationId, String processorName) throws StoreException {
        return inTransaction(conn -> {
            try (PreparedStatement ps = prepare(conn, SELECT_RUNNING, correlationId, processorName);
                 ResultSet rs = ps.executeQuery()) {
                return rs.next() ? selectEvents(conn, SELECT_GROUP_EVENTS, correlationId, processorName) : List.<Storable>of();
            }
        });
    }

    @Override
    public boolean markSent(Storable event) throws StoreException {
        return inTransaction(conn -> update(conn, MARK_SENT, event.eventId()) == 1);
    }

    @Override
    public List<Storable> findUnsent(Instant storedBefore, int limit) throws StoreException {
        return inTransaction(conn -> selectEvents(conn, SELECT_UNSENT, Timestamp.from(storedBefore), limit));
    }

    /**
     * Inserts the event once per event id; an id already stored for another correlation id or event name is rejected.
     * Returns true if the event was new.
     */
    private boolean insertEmitted(Connection conn, Storable event) throws Exception {
        int inserted = update(conn, INSERT_EMITTED,
                              event.eventId(), event.correlationId(), event.eventName(),
                              causeEventIdsJson(event), event.emittedBy(), event.emittedAt(),
                              mapper.writeValueAsString(event.headers()), event.event());
        if (inserted == 1) {
            return true;
        }
        try (PreparedStatement ps = prepare(conn, SELECT_EMITTED_IDENTITY, event.eventId());
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            String storedCorrelationId = rs.getString(1);
            String storedEventName = rs.getString(2);
            if (!Objects.equals(storedCorrelationId, event.correlationId()) || !Objects.equals(storedEventName, event.eventName())) {
                throw new StoreException("Event id " + event.eventId() + " is already stored as " + storedEventName + " of correlation id "
                                         + storedCorrelationId + ", now given as " + event.eventName() + " of correlation id " + event.correlationId());
            }
        }
        return false;
    }

    private String causeEventIdsJson(Storable event) throws Exception {
        return mapper.writeValueAsString(event.headers().getOrDefault(AMQPProps.CAUSE_EVENT_IDS, List.of()));
    }

    private static String lockStatus(Connection conn, String correlationId, String processorName) throws SQLException {
        try (PreparedStatement ps = prepare(conn, LOCK_STATUS, correlationId, processorName);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static String incrementReceived(Connection conn, String correlationId, String processorName) throws SQLException {
        try (PreparedStatement ps = prepare(conn, INCREMENT_RECEIVED, correlationId, processorName);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getString(1);
        }
    }

    /**
     * Reads rows of (event_id, event_name, correlation_id, processor_name, emitted_by, emitted_at, headers, payload).
     */
    private List<Storable> selectEvents(Connection conn, String sql, Object... params) throws Exception {
        try (PreparedStatement ps = prepare(conn, sql, params);
             ResultSet rs = ps.executeQuery()) {
            List<Storable> events = new ArrayList<>();
            while (rs.next()) {
                events.add(new Storable(rs.getString(1),
                                        rs.getString(2),
                                        rs.getString(3),
                                        rs.getString(4),
                                        rs.getString(5),
                                        rs.getTimestamp(6).toInstant().toString(),
                                        Collections.unmodifiableMap(mapper.readValue(rs.getString(7), HEADERS_TYPE)),
                                        rs.getBytes(8)));
            }
            return List.copyOf(events);
        }
    }

    private static int update(Connection conn, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = prepare(conn, sql, params)) {
            return ps.executeUpdate();
        }
    }

    private static PreparedStatement prepare(Connection conn, String sql, Object... params) throws SQLException {
        PreparedStatement ps = conn.prepareStatement(sql);
        for (int i = 0; i < params.length; i++) {
            ps.setObject(i + 1, params[i]);
        }
        return ps;
    }

    private <T> T inTransaction(SqlFunction<T> work) throws StoreException {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                T result = work.apply(conn);
                conn.commit();
                return result;
            } catch (Exception e) {
                try {
                    conn.rollback();
                } catch (SQLException re) {
                    e.addSuppressed(re);
                }
                throw e;
            }
        } catch (StoreException e) {
            throw e;
        } catch (Exception e) {
            throw new StoreException("PostgreStore failure", e);
        }
    }

    @FunctionalInterface
    private interface SqlFunction<T> {
        T apply(Connection conn) throws Exception;
    }
}
