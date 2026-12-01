# BYO-kafka

A small Kafka written from scratch in Java: a custom binary protocol, partitioned append-only logs, leader/follower replication and automatic leader failover, coordinated through ZooKeeper. About 1,800 lines with no framework, just `java.nio` sockets and the ZooKeeper client.

## What it does

- **Topics and partitions.** Creating a topic spreads its partitions over the live brokers. Partition *p* is stored on *r* consecutive brokers starting at *p*, so leadership is balanced.
- **Durable logs.** Each partition is a file of `[offset][size][bytes]` records. The offset index is rebuilt on restart, and a record torn by a crash mid-write is dropped.
- **Replication (acks = all live replicas).** The leader appends a message, copies it to every live follower, and waits for their acks before answering the producer.
- **Failover.** Brokers register as ephemeral ZooKeeper nodes. When one dies, the controller (the live broker with the lowest id) moves its partitions' leadership to a live replica. Producers and consumers refresh their metadata and carry on.
- **Catch-up.** A follower that was down answers `GAP <next offset>`, and the leader sends it everything it missed.

## Verified end to end

`./failover-demo.sh` starts ZooKeeper and three brokers in Docker, then runs four rounds. Each round writes 5 messages to each partition of `orders` (3 partitions, 2 replicas) and reads every partition back from offset 0:

| Round | Cluster state | Result |
|---|---|---|
| 1 | all brokers up | 5/5/5 messages, all ok |
| 2 | broker 1 stopped | partition 0 re-led by broker 2; 10/10/10, nothing lost |
| 3 | broker 1 restarted | broker 1 catches up on partitions 0 and 2 from offset 5 |
| 4 | broker 2 stopped | partition 0 now read from broker 1's caught-up copy; 20/20/20 |

Unit tests (`mvn test`, run inside the Docker build) cover the log, the wire format and partition assignment: 13 tests.

## Run it

Needs only Docker; no local JDK or Maven.

```bash
./failover-demo.sh                          # the four rounds above
docker compose up -d --build                # or just the cluster
docker compose --profile tools run --rm demo 1
```

Without Docker: JDK 17+, Maven and a ZooKeeper on `localhost:2181`. Run `mvn package`, then start each broker with `BROKER_ID=1 BROKER_PORT=9091 java -jar target/simple-kafka.jar`.

## Wire protocol

Every message is framed as `[length: 4 bytes][payload]`, and the payload starts with a type byte:

| Type | Request | Response |
|---|---|---|
| `0x01` / `0x11` | PRODUCE: topic, partition, message | offset |
| `0x02` / `0x12` | FETCH: topic, partition, offset, max bytes | messages from that offset |
| `0x03` / `0x13` | METADATA | live brokers, topics, partition leaders and replicas |
| `0x04` / `0x14` | CREATE_TOPIC: name, partitions, replication factor | status |
| `0x21` / `0x22` | REPLICATE (broker to broker): topic, partition, offset, message | ack, or `GAP n` |
| `0x1F` | | error text (`NOT_LEADER`, `UNKNOWN_TOPIC`, ...) |

Strings are `[length: 2 bytes][UTF-8]`; integers are big-endian.

## Layout

```
src/main/java/com/simplekafka/broker/
  SimpleKafkaBroker.java   request handling, replication, membership and leader election
  Partition.java           the on-disk log and its offset index
  Protocol.java            framing, encoders and decoders
  Assignment.java          partition placement and its ZooKeeper format
  ZookeeperClient.java     connection, ephemeral/persistent nodes, watches
src/main/java/com/simplekafka/client/
  SimpleKafkaClient.java   metadata and connections
  SimpleKafkaProducer.java retries until a new leader is elected
  SimpleKafkaConsumer.java tracks a position per partition
  Demo.java                the round-based check used by failover-demo.sh
```

## Not built (on purpose)

- consumer groups and committed offsets (positions live in the consumer)
- log segments and retention
- in-sync replica sets and leader epochs, so a follower that diverged during an unclean failover isn't truncated
- topic deletion

Each limit is marked with a `shortcut:` comment in the code.
