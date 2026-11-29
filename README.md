# kafka-from-scratch

🇧🇷 [Leia em português](README.pt-BR.md)

A messaging system inspired by [Apache Kafka](https://kafka.apache.org/), written from scratch in Java to understand how Kafka works under the hood: binary protocol, cluster coordination, log-based storage and replication.

> 🚧 **Work in progress:** stages 1–5 of 8 completed.

This project follows the series [Building Your Own Kafka-like System From Scratch](https://buildthingsuseful.medium.com/building-your-own-kafka-like-system-from-scratch-a-step-by-step-guide-d3c5f0a303c0) by Raghav. Most of the articles describe the idea behind each component without the full code, so many formats and implementation details were designed by me (see [Implementation decisions](#implementation-decisions)).

## Progress

| Stage | Component | Status |
|---|---|---|
| 1 | Project structure (Maven) | ✅ |
| 2 | Binary protocol (`Protocol`, `BrokerInfo`) | ✅ |
| 3 | ZooKeeper integration (`ZookeeperClient`) | ✅ |
| 4 | Storage layer (`Partition`) | ✅ |
| 5 | Broker (`SimpleKafkaBroker`) | ✅ |
| 6 | Client library | ⏳ |
| 7 | Producer and consumer APIs | ⏳ |
| 8 | Tests | ⏳ |

## What's implemented

### Binary protocol: `Protocol`

Clients and brokers talk through a custom binary protocol built on `ByteBuffer`. Every message starts with **1 type byte**, followed by its fields in a fixed layout. Strings and arrays are always length-prefixed.

| Type | Code | Layout |
|---|---|---|
| `PRODUCE` | `0x01` | `[type][topic][4 partition][4 msg len][msg]` |
| `FETCH` | `0x02` | `[type][topic][4 partition][8 offset][4 maxBytes]` |
| `METADATA` | `0x03` | `[type]` |
| `CREATE_TOPIC` | `0x04` | `[type][topic][4 partitions][2 replication factor]` |
| `REPLICATE` | `0x05` | `[type][topic][4 partition][8 offset][4 msg len][msg]` |
| `TOPIC_NOTIFICATION` | `0x06` | `[type][topic]` |
| `PRODUCE_RESPONSE` | `0x11` | `[type][8 offset]` |
| `FETCH_RESPONSE` | `0x12` | `[type][4 count]` + per message: `[8 offset][4 len][msg]` |
| `METADATA_RESPONSE` | `0x13` | `[type]` + brokers + topics → partitions → replicas |
| `ERROR_RESPONSE` | `0x14` | `[type][error message]` |
| `CREATE_TOPIC_RESPONSE` | `0x15` | `[type]` |
| `REPLICATE_RESPONSE` | `0x16` | `[type][8 offset]` |

`[topic]` and other strings = `[2-byte length][N UTF-8 bytes]`. Numbers are big-endian.

### Coordination: `ZookeeperClient`

A wrapper around the official ZooKeeper client that handles:

- **Connection and session:** waits for the connection with a `CountDownLatch` and reconnects if the session expires
- **Persistent nodes:** topic and partition configuration (`/topics/...`)
- **Ephemeral nodes:** registration of live brokers (`/brokers/ids/<id>`). If a broker dies, its node disappears on its own
- **Watches:** callbacks for changes to a node or its children, re-registered on every trigger, since ZooKeeper watches only fire once

![ZooKeeper node tree used by the cluster](docs/zookeeper-tree.en.png)

### Storage: `Partition`

Each partition is an **append-only log** split into **segments** of up to 1 MB. Each segment is a pair of files named after the first offset it contains:

```
data/1/orders-0/                  ← data/<broker>/<topic>-<partition>
├── 00000000000000000000.log      ← messages: [4-byte length][message]...
├── 00000000000000000000.index    ← 16-byte entries: [8 offset][8 position in .log]
├── 00000000000000001523.log
└── 00000000000000001523.index
```

- **`append`:** writes to the end of the active segment, calls `force(true)` for durability and records the position in the index. Rolls over to a new segment when the current one is full
- **`readMessages(offset, maxBytes)`:** finds the right segment, uses the index to jump straight to the message and reads sequentially, crossing segment boundaries if needed
- **Recovery:** on startup, loads existing segments and computes the next offset from the last index. Data survives restarts
- **Concurrency:** a `ReadWriteLock` allows concurrent reads and one write at a time

### Broker: `SimpleKafkaBroker`

The process that ties everything together: it accepts connections, stores partitions on disk and coordinates the cluster through ZooKeeper.

- **Server:** a non-blocking `ServerSocketChannel` accepts connections and a thread pool serves each client. The first byte of each request picks the handler
- **Cluster:** each broker registers an ephemeral node and watches `/brokers/ids` to know who is alive
- **Controller:** the first broker to create the ephemeral `/controller` node becomes the controller. If it dies, the node disappears and the others compete for the role
- **Topics:** only the controller creates topics. Partitions are assigned round-robin (partition *p* → leader `brokers[p % n]`, replicas on the following brokers) and stored in ZooKeeper as `"leader:replica1,replica2"`. The other brokers are told through a `TOPIC_NOTIFICATION`
- **PRODUCE:** only the partition **leader** accepts writes. Other brokers answer `Not the leader`, so there is a single offset order
- **FETCH:** any broker holding a replica of the partition can answer
- **Replication:** after the `append`, the leader sends a `REPLICATE` to each follower and waits for the acknowledgment before answering the client. The follower only writes if the offset is exactly the next one it expects, so a replica never goes out of order
- **Failover:** when a broker dies, the controller looks for partitions left without a leader, promotes the first live replica and updates ZooKeeper. Brokers re-read the new leader and the partition accepts writes again, continuing the offset sequence

```
broker 1 (leader of partition 0) dies
  → node /brokers/ids/1 disappears
  → broker 2 becomes controller
  → partition 0: "1:1,2" → "2:1,2"
  → PRODUCE to partition 0 now goes to broker 2 and continues from the next offset
```

## Implementation decisions

Places where this project differs from the articles or fills in what they don't show:

- **Protocol layouts:** the articles only give method signatures. The byte formats in the table above, especially the responses, were designed here.
- **Dense index instead of sparse:** the article mentions a sparse index, but describes lookups that compute the position directly from the offset (`relative offset × 16`), which only works with one entry per message. I went with a dense index, which also allows recovering the next offset from the `.index` file size alone.
- **Fixes to the Stage 3 article code:**
  - the article's `connect()` created `/controller` as a persistent node, which broke controller election (it relies on creating that same node as ephemeral)
  - the article's `watchNode` never re-registered the watch, so it only detected the first change
  - parent paths (e.g. `/brokers/ids`) are now created recursively
- **Broker (Stage 5):**
  - **Synchronous replication:** the article replicates on separate threads without waiting. Here the leader waits for each follower to acknowledge (a simplified `acks=all`), which prevents two messages from reaching the replica out of order
  - **`Not the leader` instead of forwarding:** a PRODUCE sent to the wrong broker gets an error instead of being forwarded to the leader. Finding the leader is the client's job (Stage 6), as in Kafka
  - **`TOPIC_NOTIFICATION` reused:** the same message that announces a new topic also signals that leaders changed. When a broker receives it for a topic it already has, it re-reads the leaders from ZooKeeper
  - **ZooKeeper format:** plain strings (`"2:1,2"`) instead of the article's JSON

## Known limitations

- **A lagging follower never catches up:** a replica that missed messages (for example, while it was down) rejects every new one. In Kafka, followers fetch what they are missing from the leader
- **No preferred leader election:** whichever broker starts first takes over partitions whose leader is still down, and never hands them back
- **No TCP framing:** each request is read in a single read of up to 1 KB, so large messages get cut off

## Running

**Requirements:** Java 21, Maven and Docker (for ZooKeeper).

```bash
# ZooKeeper
docker run -d --name zookeeper -p 2181:2181 zookeeper:3.8

# build the jar
mvn package

# start two brokers (arguments: id, port, ZooKeeper port), each in its own terminal
java -jar target/simple-kafka-1.0-SNAPSHOT.jar 1 9091 2181
java -jar target/simple-kafka-1.0-SNAPSHOT.jar 2 9092 2181
```

`Main` is a manual test client: it creates topics, produces and consumes messages, and runs an interactive failover test (stop broker 1 and check that broker 2 takes over without losing messages).

## Structure

```
src/main/java/com/
├── Main.java                    # manual test client
└── simplekafka/broker/
    ├── BrokerInfo.java          # broker data (id, host, port)
    ├── Protocol.java            # binary protocol encode/decode
    ├── ZookeeperClient.java     # coordination via ZooKeeper
    ├── Partition.java           # segmented on-disk log
    └── SimpleKafkaBroker.java   # the broker: networking, cluster, replication and failover
```
