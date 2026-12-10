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

package org.frozenarc.raindrops.adaptors.broker;


import com.rabbitmq.client.*;
import org.frozenarc.raindrops.core.amqp.AMQPBroker;
import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.amqp.DeadLetter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

/**
 * Author: manan
 * One durable direct exchange: consumer name = queue, event name = routing key.
 * <p>
 * Publishing and consuming use separate connections, so a publisher blocked by the broker never stalls acks.
 * Publishing uses a fixed pool of maxPublishChannels slots, each holding at most one confirm channel.
 * <p>
 * Each consumer owns a Subscription whose channel is replaced when the broker closes it (soft error) or cancels
 * the consumer; connection loss (hard error) is left to automatic recovery. Every replacement bumps the
 * subscription's generation; deliveries carry their generation in the x-rd-broker-gen header, and acks/nacks of an older
 * generation are skipped, since the broker already requeued those deliveries when the old channel closed.
 */
public class RabbitMQBroker implements AMQPBroker, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RabbitMQBroker.class);
    private static final long CONFIRM_TIMEOUT_MILLIS = 5_000;
    private static final long SLOT_TIMEOUT_MILLIS = 5_000;
    private static final long RESUBSCRIBE_DELAY_MILLIS = 5_000;
    private static final String GENERATION_HEADER = AMQPProps.BROKER_HEADER_PREFIX + "gen";
    private static final String GET_GENERATION_HEADER = AMQPProps.BROKER_HEADER_PREFIX + "get-gen";

    private final Connection publishConnection;
    private final Connection consumeConnection;
    private final BlockingQueue<PublishSlot> publishSlots;
    private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();
    private final Map<String, Active> getChannels = new ConcurrentHashMap<>();
    private final ScheduledExecutorService resubscriber = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "raindrops-resubscriber");
        thread.setDaemon(true);
        return thread;
    });
    private final ExecutorService consumerDispatch;
    private final String exchange;
    private final int prefetch;
    private volatile boolean closing;

    /**
     * consumerThreads must be at least the number of queues consumed at once (processors, plus the dead letter queue
     * if it is listened to): a receiver may block, and amqp-client runs a channel's deliveries on one dispatch thread
     * at a time, so with fewer threads a blocked receiver holds a thread other queues need. The threads are platform
     * threads: blocking socket I/O on a virtual thread closes the socket when the thread is interrupted.
     */
    public RabbitMQBroker(ConnectionFactory factory, String exchange, int prefetch, int maxPublishChannels, int consumerThreads) {
        if (maxPublishChannels < 1) {
            throw new IllegalArgumentException("maxPublishChannels must be at least 1");
        }
        if (consumerThreads < 1) {
            throw new IllegalArgumentException("consumerThreads must be at least 1");
        }
        this.exchange = exchange;
        this.prefetch = prefetch;
        this.publishSlots = new ArrayBlockingQueue<>(maxPublishChannels);
        this.consumerDispatch = Executors.newFixedThreadPool(consumerThreads, Thread.ofPlatform().name("rd-consumer-", 0).factory());
        try {
            factory.setAutomaticRecoveryEnabled(true);
            this.publishConnection = factory.newConnection("raindrops-publisher");
            this.consumeConnection = factory.newConnection(consumerDispatch, "raindrops-consumer");
            Channel channel = newPublishChannel();
            channel.exchangeDeclare(exchange, BuiltinExchangeType.DIRECT, true);
            channel.abort();
            for (int i = 0; i < maxPublishChannels; i++) {
                publishSlots.offer(new PublishSlot());
            }
        } catch (IOException | TimeoutException e) {
            consumerDispatch.shutdownNow();
            throw new IllegalStateException("Unable to connect to RabbitMQ", e);
        }
    }

    @Override
    public void send(String routingKey, byte[] event, AMQPProps props) throws AMQPException {
        AMQP.BasicProperties basicProps = MessageProperties.PERSISTENT_BASIC.builder()
                                                                            .correlationId(props.correlationId())
                                                                            .type(props.type())
                                                                            .appId(props.appId())
                                                                            .messageId(props.messageId())
                                                                            .timestamp(props.timestamp() == null ? null : Date.from(props.timestamp()))
                                                                            .contentType("application/json")
                                                                            .headers(props.headers())
                                                                            .build();

        PublishSlot slot;
        try {
            slot = publishSlots.poll(SLOT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AMQPException("Interrupted while waiting for a publish channel for " + routingKey, e);
        }
        if (slot == null) {
            throw new AMQPException("No publish channel free within " + SLOT_TIMEOUT_MILLIS + " ms for " + routingKey);
        }
        boolean timedOut = false;
        try {
            if (slot.channel == null || !slot.channel.isOpen()) {
                slot.channel = newPublishChannel();
            }
            slot.channel.basicPublish(exchange, routingKey, basicProps, event);
            if (!slot.channel.waitForConfirms(CONFIRM_TIMEOUT_MILLIS)) {
                throw new RuntimeException("Broker nacked " + routingKey);
            }
        } catch (TimeoutException ex) {
            timedOut = true;
            throw new AMQPException("No confirm within " + CONFIRM_TIMEOUT_MILLIS + " ms for " + routingKey, ex);
        } catch (InterruptedException e) {
            timedOut = true;
            Thread.currentThread().interrupt();
            throw new AMQPException("Interrupted while waiting for confirm of " + routingKey, e);
        } catch (Exception ex) {
            throw new AMQPException(ex);
        } finally {
            if (slot.channel == null || timedOut || !slot.channel.isOpen()) {
                discard(slot);
            }
            publishSlots.offer(slot);
        }
    }

    private Channel newPublishChannel() throws IOException {
        Channel channel = publishConnection.createChannel();
        channel.confirmSelect();
        return channel;
    }

    private static void discard(PublishSlot slot) {
        abortQuietly(slot.channel);
        slot.channel = null;
    }

    @Override
    public void receive(String consumerName, BiConsumer<byte[], AMQPProps> consumer) {
        Subscription sub = new Subscription(consumer);
        subscriptions.put(consumerName, sub);
        try {
            subscribe(consumerName, sub);
        } catch (Exception e) {
            subscriptions.remove(consumerName);
            throw new IllegalStateException("Unable to start consumer " + consumerName, e);
        }
    }

    /**
     * Marks the subscription cancelled, so it is never resubscribed, and cancels the consumer on its current
     * channel. The subscription and its channel stay, so deliveries already received can still be acked or nacked.
     * A channel closed at this moment needs no cancel: its deliveries are requeued and nothing resubscribes.
     */
    @Override
    public void cancel(String queue) throws AMQPException {
        Subscription sub = subscriptions.get(queue);
        if (sub == null) {
            return;
        }
        synchronized (sub) {
            if (sub.cancelled) {
                return;
            }
            sub.cancelled = true;
            Channel channel = sub.active.channel();
            if (!channel.isOpen()) {
                return;
            }
            try {
                channel.basicCancel(sub.consumerTag);
            } catch (Exception e) {
                throw new AMQPException(e);
            }
        }
    }

    /**
     * Declares on a short-lived channel, so queues nobody consumes (dead letter) hold no idle channel.
     */
    @Override
    public boolean bindQueue(String queue, String routingKey) {
        Channel channel = null;
        try {
            channel = consumeConnection.createChannel();
            channel.queueDeclare(queue, true, false, false, null);
            channel.queueBind(queue, exchange, routingKey);
            return true;
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            abortQuietly(channel);
        }
    }

    /**
     * Fetches without autoAck on a per-queue get channel, separate from any consumer of the same queue.
     * The message carries the get channel's generation in x-rd-broker-get-gen, so ack and nack go back to that channel.
     */
    @Override
    public DeadLetter get(String queue) {
        Active active = getChannel(queue);
        try {
            GetResponse response = active.channel().basicGet(queue, false);
            if (response == null) {
                return new DeadLetter(null, null);
            }
            Map<String, Object> headers = new HashMap<>(Optional.ofNullable(response.getProps().getHeaders()).orElse(Map.of()));
            headers.remove(GENERATION_HEADER);
            headers.put(GET_GENERATION_HEADER, active.generation());
            AMQP.BasicProperties basicProps = response.getProps();
            return new DeadLetter(response.getBody(),
                                  new AMQPProps(basicProps.getCorrelationId(),
                                                basicProps.getMessageId(),
                                                basicProps.getAppId(),
                                                basicProps.getTimestamp() == null ? null : basicProps.getTimestamp().toInstant(),
                                                basicProps.getType(),
                                                queue,
                                                Map.of(),
                                                Map.copyOf(headers),
                                                response.getEnvelope().getDeliveryTag(),
                                                response.getEnvelope().isRedeliver()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Reuses the queue's get channel while it is open; a closed one is replaced with the next generation,
     * and the broker has already requeued the messages fetched on it.
     */
    private Active getChannel(String queue) {
        return getChannels.compute(queue, (q, active) -> {
            if (active != null && active.channel().isOpen()) {
                return active;
            }
            try {
                return new Active(consumeConnection.createChannel(), active == null ? 1 : active.generation() + 1);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    @Override
    public void ack(long deliveryTag, AMQPProps props) throws AMQPException {
        Channel channel = currentChannel(props);
        if (channel == null) {
            log.warn("{}: skipping ack of {} from a replaced channel; broker requeued it", props.queue(), props.correlationId());
            return;
        }
        try {
            channel.basicAck(deliveryTag, false);
        } catch (Exception e) {
            throw new AMQPException(e);
        }
    }

    @Override
    public void nack(long deliveryTag, AMQPProps props) throws AMQPException {
        Channel channel = currentChannel(props);
        if (channel == null) {
            log.warn("{}: skipping nack of {} from a replaced channel; broker requeued it", props.queue(), props.correlationId());
            return;
        }
        try {
            channel.basicNack(deliveryTag, false, true);
        } catch (Exception e) {
            throw new AMQPException(e);
        }
    }

    @Override
    public void close() {
        closing = true;
        resubscriber.shutdownNow();
        try {
            consumeConnection.close();
            publishConnection.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            consumerDispatch.shutdown();   // amqp-client does not shut down an executor it was given
        }
    }

    /**
     * Opens a channel and starts consuming; queues are never redeclared, so a deleted queue stays deleted.
     * The new Active is published before basicConsume, so the first delivery already sees its generation.
     */
    private void subscribe(String queue, Subscription sub) {
        Channel channel = null;
        try {
            channel = consumeConnection.createChannel();
            long generation = sub.active == null ? 1 : sub.active.generation() + 1;
            sub.active = new Active(channel, generation);
            Channel finalChannel = channel;
            channel.addShutdownListener(cause -> onShutdown(queue, sub, finalChannel, cause));
            channel.basicQos(prefetch);
            sub.consumerTag = channel.basicConsume(queue,
                                                   false,
                                                   (consumerTag, delivery) -> deliver(queue, sub, generation, delivery),
                                                   consumerTag -> onCancel(queue, sub, finalChannel));
        } catch (Exception e) {
            abortQuietly(channel);
            throw new RuntimeException(e);
        }
    }

    /**
     * Last line of defence: an exception escaping here makes amqp-client close the channel as app-initiated,
     * which is not recovered. A delivery left unacked is redelivered once consumer_timeout closes the channel
     * and onShutdown resubscribes.
     */
    private void deliver(String queue, Subscription sub, long generation, Delivery delivery) {
        Map<String, Object> headers = new HashMap<>(Optional.ofNullable(delivery.getProperties().getHeaders()).orElse(Map.of()));
        headers.remove(GET_GENERATION_HEADER);
        headers.put(GENERATION_HEADER, generation);
        try {
            AMQP.BasicProperties basicProps = delivery.getProperties();
            sub.consumer.accept(delivery.getBody(),
                                new AMQPProps(basicProps.getCorrelationId(),
                                              basicProps.getMessageId(),
                                              basicProps.getAppId(),
                                              basicProps.getTimestamp() == null ? null : basicProps.getTimestamp().toInstant(),
                                              basicProps.getType(),
                                              queue,
                                              Map.of(),
                                              Map.copyOf(headers),
                                              delivery.getEnvelope().getDeliveryTag(),
                                              delivery.getEnvelope().isRedeliver()));
        } catch (Exception ex) {
            log.error("{}: receiver failed for {}", queue, delivery.getProperties().getCorrelationId(), ex);
        }
    }

    /**
     * Runs on the connection thread: never blocks, only schedules.
     * Hard errors are connection loss, handled by automatic recovery; app-initiated closes are ours (close, abort).
     */
    private void onShutdown(String queue, Subscription sub, Channel channel, ShutdownSignalException cause) {
        if (closing || cause.isInitiatedByApplication() || cause.isHardError()) {
            return;
        }
        log.warn("{}: consumer channel closed by broker: {}", queue, cause.getMessage());
        scheduleResubscribe(queue, sub, channel, RESUBSCRIBE_DELAY_MILLIS);
    }

    private void onCancel(String queue, Subscription sub, Channel channel) {
        if (closing || sub.cancelled) {
            return;
        }
        log.warn("{}: consumer cancelled by broker", queue);
        scheduleResubscribe(queue, sub, channel, 0);
    }

    private void scheduleResubscribe(String queue, Subscription sub, Channel failed, long delayMillis) {
        try {
            resubscriber.schedule(() -> resubscribe(queue, sub, failed), delayMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            log.debug("{}: resubscriber stopped", queue);
        }
    }

    /**
     * Single-threaded: a task whose failed channel was already replaced by an earlier task does nothing.
     * Aborting the failed channel requeues its unacked deliveries.
     * A deleted queue (404) stops the consumer for good; removing the subscription makes pending tasks no-ops.
     * Holds the subscription's lock, so it never overlaps cancel; a cancelled subscription is not resubscribed.
     */
    private void resubscribe(String queue, Subscription sub, Channel failed) {
        synchronized (sub) {
            if (closing || sub.cancelled || subscriptions.get(queue) != sub || sub.active.channel() != failed) {
                return;
            }
            abortQuietly(failed);
            try {
                subscribe(queue, sub);
                log.info("{}: consumer resubscribed", queue);
            } catch (Exception e) {
                if (isQueueNotFound(e)) {
                    subscriptions.remove(queue, sub);
                    log.error("{}: queue no longer exists, consumer stopped", queue);
                    return;
                }
                log.error("{}: resubscribe failed, retrying in {} ms", queue, RESUBSCRIBE_DELAY_MILLIS, e);
                scheduleResubscribe(queue, sub, sub.active.channel(), RESUBSCRIBE_DELAY_MILLIS);
            }
        }
    }

    private static boolean isQueueNotFound(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ShutdownSignalException sse
                && sse.getReason() instanceof AMQP.Channel.Close close
                && close.getReplyCode() == AMQP.NOT_FOUND) {
                return true;
            }
        }
        return false;
    }

    /**
     * The channel that delivered or fetched this message, or null when that channel has since been replaced.
     */
    private Channel currentChannel(AMQPProps props) throws AMQPException {
        Object getGeneration = props.headers().get(GET_GENERATION_HEADER);
        if (getGeneration != null) {
            Active active = getChannels.get(props.queue());
            return active != null && active.generation() == ((Number) getGeneration).longValue()
                   ? active.channel()
                   : null;
        }
        Subscription sub = subscriptions.get(props.queue());
        if (sub == null) {
            throw new AMQPException("No consumer for " + props.queue());
        }
        Active active = sub.active;
        return active.generation() == ((Number) props.headers().getOrDefault(GENERATION_HEADER, -1L)).longValue()
               ? active.channel()
               : null;
    }

    private static void abortQuietly(Channel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.abort();
        } catch (Exception e) {
            log.debug("Unable to abort channel {}", channel.getChannelNumber(), e);
        }
    }

    /**
     * Held by one thread at a time; the queue hand-off makes the channel field visible to the next holder.
     */
    private static final class PublishSlot {
        private Channel channel;
    }

    private static final class Subscription {
        private final BiConsumer<byte[], AMQPProps> consumer;
        private volatile Active active;
        private volatile String consumerTag;
        private volatile boolean cancelled;

        private Subscription(BiConsumer<byte[], AMQPProps> consumer) {
            this.consumer = consumer;
        }
    }

    private record Active(Channel channel, long generation) {
    }
}
