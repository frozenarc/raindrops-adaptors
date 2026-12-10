# RainDrops Adaptors

[![Maven Central](https://img.shields.io/maven-central/v/org.frozenarc/raindrops-adaptors)](https://central.sonatype.com/artifact/org.frozenarc/raindrops-adaptors)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Ready-to-use implementations of the [RainDrops](https://github.com/frozenarc/raindrops-core) interfaces:

| Class | Implements | Built on |
|---|---|---|
| `PostgreStore` | `EventStore` | PostgreSQL 13+, any `javax.sql.DataSource` (HikariCP included). `createSchema()` creates its tables. |
| `RabbitMQBroker` | `AMQPBroker` | RabbitMQ 3.x / 4.x: publisher confirms, separate publish and consume connections, automatic channel recovery |
| `JacksonEventCodec` | `EventCodec` | Jackson `ObjectMapper` |

```xml
<dependency>
    <groupId>org.frozenarc</groupId>
    <artifactId>raindrops-adaptors</artifactId>   <!-- brings raindrops-core -->
    <version>0.1.0</version>
</dependency>
```

```java
PostgreStore store = new PostgreStore(dataSource, mapper);
store.createSchema();

RabbitMQBroker broker = new RabbitMQBroker(connectionFactory, "raindrops", 10, publishChannels, consumerThreads);

RainDrops rainDrops = new RainDrops(processors, injectees, broker, new JacksonEventCodec(mapper), store);
```

Documentation lives in the core repository:
[README](https://github.com/frozenarc/raindrops-core#readme) ·
[Quickstart](https://github.com/frozenarc/raindrops-core/blob/main/QUICKSTART.md) ·
[Tutorial](https://github.com/frozenarc/raindrops-core/blob/main/TUTORIAL.md)

Requires JDK 25. Licensed under the Apache License 2.0.
