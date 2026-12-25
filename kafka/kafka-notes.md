# Kafka Notes

My study notes for learning Kafka and preparing for interviews.

Each topic follows the same layout:

- **Explanation**: what it is, in plain words
- **Points to tell the interviewer**: the bullets that must be in my answer
- **Interview answer**: how I'd say it out loud
- **Mistakes I made**: things I got wrong while practicing, so I don't repeat them
- **My questions**: things I was confused about, with the answers
- **Likely interview questions**: quick question-and-answer practice

---

## Progress

| # | Section | Status |
|---|---|---|
| 1 | Basics | Done |
| 2 | How Kafka stores data (topics, partitions, offsets, segments, retention) | Done |
| 3 | Producers | Done |
| 4 | Consumers | Done |
| 5 | Reliability and replication | Done |
| 6 | Cluster management (ZooKeeper vs. KRaft) | Next |
| 7 | Hands-on (Docker, CLI, simple producer/consumer) | |
| 8 | Schemas (JSON, Avro, Protobuf, Schema Registry) | |
| 9 | Ecosystem (Kafka Connect, Kafka Streams, ksqlDB) | |
| 10 | Transactions and exactly-once | |
| 11 | Security (TLS, SASL, ACLs) | |
| 12 | Operations and monitoring | |
| 13 | Design patterns (event-driven, outbox, DLQ) | |

---

# Section 1: Basics

## 1.1 What is Kafka?

### Explanation

Kafka is a distributed event streaming platform. At its core, it's an **append-only log**: a list of events where new ones are only added at the end and old ones are never changed.

**The problem it solves.** Imagine an online shop. When an order is placed, payment, inventory, email, analytics and shipping all need to know. If the order service calls each one directly:

- It has to know about every service (tight coupling). Adding a new service means changing the order service.
- If one service is down, the order might fail.
- It's slow, because it waits for every call.
- Traffic spikes hit every service at once.

With Kafka in the middle, the order service just writes "Order 123 placed" to Kafka and moves on. Each service reads it when it's ready. A new service can start reading without anyone else changing. If a service is down, events wait in Kafka until it comes back.

```
                              ┌──> Payment
                              ├──> Inventory
Order Service ──> [ Kafka ] ──┼──> Email
                              ├──> Analytics
                              └──> Shipping
```

**Messaging vs. event streaming.**

- Traditional messaging (RabbitMQ, SQS) is like the postal service: the message is delivered and then gone.
- Event streaming (Kafka) is like a newspaper archive: events are recorded and kept, and anyone can read them, now or later, from any point.

**An event** is a record that something happened, in the past tense: "Order 123 was placed." Events aren't edited. If the order is cancelled, a new event is added: "Order 123 was cancelled."

**Queue vs. pub/sub vs. log, and how Kafka does all three:**

- **Queue:** each message goes to one worker. In Kafka: consumers **in the same group** share the partitions.
- **Pub/sub:** each message goes to every subscriber. In Kafka: **different groups** each get every message.
- **Log:** messages are stored and can be replayed. In Kafka: everything is stored, and any group can rewind.

**When to use Kafka:**

- Many services need to react to the same events
- Large amounts of data (logs, clicks, sensor readings, transactions)
- Need to replay or reprocess past data
- Real-time pipelines, analytics, event-driven systems

**When it's overkill:**

- Small apps with little traffic
- Request/response ("give me user 42's profile"). Use an API for that.
- Complex per-message routing. RabbitMQ is often better.

### Points to tell the interviewer

- Distributed event streaming platform, at its core a distributed **append-only log**
- **Producers** write events to **topics**, **consumers** subscribe to topics and read them
- Topics are split into **partitions**, distributed across **brokers** → **high throughput** (parallel reads and writes)
- Partitions are **replicated** across brokers → **fault tolerance**
- Key difference from a message queue: **messages aren't deleted after being consumed**. They're kept for a retention period and can be **replayed**
- **Decouples** microservices
- Use cases: activity tracking, log aggregation, real-time pipelines, event-driven architecture

### Interview answer

> "Kafka is a distributed event streaming platform. At its core, it's a distributed, append-only log.
>
> Applications called producers write events to topics, and other applications called consumers subscribe to those topics to read the events.
>
> Each topic is split into multiple partitions, which are distributed across the brokers in a cluster. That's how Kafka gets high throughput, because reads and writes happen in parallel on different brokers.
>
> Each partition is also replicated, meaning copies are kept on other brokers. So if one broker goes down, another broker with a copy takes over and no data is lost. That's how Kafka achieves fault tolerance.
>
> The key difference from a traditional message queue is that Kafka doesn't delete messages after they're consumed. It keeps them for a configured retention period, so multiple consumers can read the same data, and old events can be replayed.
>
> Because it sits in the middle, it decouples microservices. It's commonly used for activity tracking, log aggregation, real-time data pipelines and event-driven architectures."

### Mistakes I made

- **Said fault tolerance comes from partitions being spread across brokers.** Wrong. Spreading gives **throughput**. **Replication** (copies on other brokers) gives **fault tolerance**. Without replication, if a broker dies, its partitions are lost.
  - Spread across brokers → throughput
  - Replicated across brokers → fault tolerance
- Said "consumer consumes from the particular partitions." Better: consumers **subscribe to topics**, and Kafka **assigns** partitions to them within a consumer group.
- Only said "used for asynchronous communication." That makes Kafka sound like a plain queue. Always mention that it **stores** messages and allows **replay**.
- "a event" → "**an** event"; "shared across brokers" → "**distributed** across brokers"; "workers" → "**brokers**"; "active tracking" → "**activity** tracking".

### Tip

Give the short answer first, then stop. Let the interviewer ask follow-ups. Keep these ready for follow-ups:

- Ordering is only within a partition, and the same key goes to the same partition
- Offsets track each consumer's position
- Consumer groups: same group shares work, different groups each get everything
- Replication: leader and followers, in-sync replicas
- KRaft (or ZooKeeper in older versions) manages cluster metadata

---

## 1.2 Core vocabulary

| Term | Plain meaning |
|---|---|
| Event / Message / Record | One piece of data written to Kafka (all three words mean the same thing) |
| Producer | Application that **writes** events |
| Consumer | Application that **reads** events |
| Topic | Named stream of events, like `orders` |
| Partition | A piece of a topic. Where data really lives. Order guaranteed inside one partition |
| Offset | A message's position number inside a partition |
| Broker | One Kafka server |
| Cluster | A group of brokers working together |
| Consumer group | Consumers that share the work of reading a topic |
| Replication | Copies of each partition on several brokers |

**A message has:**

```
Key:       "customer-42"                    ← optional, decides the partition
Value:     {"orderId":123,"amount":1499}    ← the actual data
Timestamp: 2026-12-18T10:05:00Z
Headers:   {"source": "web-app"}            ← optional extra info
```

To Kafka the value is just bytes. It could be JSON, text, Avro or Protobuf. The producer and consumer decide what it means.

---

## 1.3 Cluster, broker, topic and partition: how they fit together

### My question

> "Is the topic inside the cluster, or is the broker inside the cluster and the broker has the topic, or are there separate brokers?"

### Explanation

- **Broker** = one server running Kafka.
- **Cluster** = a group of brokers working together. It isn't a separate machine, just the name for all the brokers together. Every broker belongs to a cluster, even a cluster of one.
- **Topic** = a **logical** name that belongs to the **whole cluster**, not to one broker.
- **Partition** = the **physical** piece of a topic. Partitions are what actually sit on brokers' disks.

**No single broker "has" a topic. Each broker holds some of its partitions.**

```
┌──────────────────── Kafka Cluster ────────────────────┐
│   Broker 1           Broker 2           Broker 3      │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐     │
│  │ orders-0 │      │ orders-1 │      │ orders-2 │     │
│  └──────────┘      └──────────┘      └──────────┘     │
└───────────────────────────────────────────────────────┘
```

A broker isn't dedicated to one topic. It holds partitions from many topics.

**Analogy:** a city library system.

- Cluster = the whole library system
- Broker = one branch building
- Topic = a book series ("Harry Potter")
- Partition = each book in the series, kept at different branches

You can ask any broker, and it tells you which broker holds which partition. Producers and consumers then talk directly to the right broker.

**Hierarchy:**

```
Cluster                  ← the whole system
 ├── Brokers             ← the physical servers
 └── Topics              ← logical names, belong to the cluster
      └── Partitions     ← the real data, each placed on a broker
           └── Messages  ← in order, each with an offset
```

**Key line to remember:** topics are logical, partitions are physical.

---

## 1.4 Why "3"? Brokers, partitions and replication factor

### My question

> "Why did you use 3 brokers and not 4? Is it related to in-sync replicas?"

### Explanation

There are **three separate numbers**, and they're independent:

| Number | Meaning | Decided when |
|---|---|---|
| Number of brokers | Servers in the cluster | Setting up the cluster |
| Number of partitions | Pieces a topic is split into | Creating each topic |
| Replication factor (RF) | Copies of each partition | Per topic |

**Only rule:** replication factor ≤ number of brokers (two copies on the same broker would die together).

3 brokers in the diagrams was just for simplicity. A cluster can have any number.

**Why RF = 3 is the common best practice (yes, it's about in-sync replicas):**

- **ISR (in-sync replicas)** = copies that are fully caught up with the leader.
- **`min.insync.replicas`** = minimum number of in-sync copies needed to accept a write (when the producer uses `acks=all`).

| Setup | One broker dies |
|---|---|
| RF 1 | Data lost |
| RF 2, min ISR 2 | Writes stop |
| RF 2, min ISR 1 | Writes continue on one copy only (risky) |
| **RF 3, min ISR 2** | **Writes continue, and every write is still on 2 machines** |

RF 3 with min ISR 2 is the smallest setup that is both safe and still available when one broker fails. It also lets you take one broker down for maintenance.

More copies (4 or 5) cost more disk and network and make writes a bit slower. RF 5 is used when you need to survive two failures at once.

**Majority voting (odd numbers):** the cluster's **controllers** (KRaft, or ZooKeeper in older Kafka) decide things by majority vote. 3 controllers survive 1 failure, and 4 still survive only 1, so controller groups are **3 or 5**. That's about controllers, not the total number of brokers.

### Points to tell the interviewer

- Brokers, partitions and replication factor are independent numbers. RF ≤ brokers.
- RF 3 + `min.insync.replicas = 2` + `acks=all` tolerates one broker failure without losing data or stopping writes.
- Controller quorums use odd numbers (3 or 5) because of majority voting.

---

## 1.5 How partitions give high throughput

### My question

> "Each topic is split into partitions spread across brokers, which gives high throughput because reads and writes happen in parallel. Can you explain this?"

### Explanation

**The problem:** one log on one machine is limited by that one machine's disk, network and CPU. And only one consumer in a group could read it.

**The fix:** split the topic into partitions on different brokers. Now several disks, network cards and CPUs work at the same time. If one broker handles 100 MB/s, three brokers handle about 300 MB/s. Need more? Add brokers and partitions. This is **horizontal scaling**.

**Analogy:** supermarket checkout. One counter means one long queue. Three counters bill three customers at once. Counters = partitions, cashiers = consumers, customers = messages.

**Parallel writes:** each message goes to one partition (chosen by key), sent to that partition's leader broker. Different brokers write to their own disks at the same time.

**Parallel reads:** in a consumer group, each partition goes to exactly one consumer, so consumers process at the same time.

**Important limit:** the number of partitions is the **maximum parallelism** for one consumer group. 3 partitions + 5 consumers → 2 consumers sit idle.

**Ordering still works:** order is only needed per key (per customer, per order). Same key → same partition → in order. Different keys → processed in parallel elsewhere.

Other reasons Kafka is fast: sequential disk writes, page cache, zero-copy, batching and compression (see Segments, and the Producers section).

### Interview answer

> "A single broker has limited disk, network and CPU. By splitting a topic into partitions and spreading them across brokers, Kafka lets many brokers handle reads and writes for the same topic at the same time. Producers write to different partitions on different brokers in parallel, and within a consumer group, each partition is assigned to one consumer, so consumers also work in parallel. The number of partitions sets the maximum parallelism for a consumer group, and ordering is kept per partition, which is why related messages share a key."

### Likely interview questions

- **I added more consumers but throughput didn't improve. Why?** → More consumers than partitions. The extra ones are idle.

---

# Section 2: How Kafka Stores Data

**The big idea:** Kafka stores messages in an append-only log. New messages are added at the end, and old ones are never changed. Like a bank passbook: every transaction goes on the next line, nothing is edited, and you can read from any line.

---

## 2.1 Topics

### Explanation

A **topic** is a named place where related messages are stored, like `orders`, `payments` or `user-signups`. Every message goes into some topic. Producers write to a topic, and consumers read from a topic.

**Analogy:** WhatsApp groups. "Family," "Office," "College friends": each is a separate stream. Topic = group, producer = someone posting, consumer = someone reading. Reading doesn't delete the message.

Three things to remember:

1. **Append-only.** Messages are only added at the end and never edited. A change is a new event ("order 7 cancelled"), not an edit.
2. **Reading doesn't delete.** Many services can read the same message. It's only removed when retention expires.
3. **A topic is a logical name.** The real data lives in its partitions, spread across brokers.

**Content:** Kafka doesn't look inside messages. They're just bytes (JSON, text, Avro, Protobuf).

**Naming:** pick a clear pattern (`orders`, `orders.created`, `payments.failed`). One topic per type of event, not one big `events` topic.

**Creating a topic:**

```bash
kafka-topics.sh --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 3 \
  --bootstrap-server localhost:9092
```

You choose the name, the number of partitions and the replication factor. Retention can be set per topic too.

### Points to tell the interviewer

- Logical category/stream of events (`orders`, `payments`)
- Producers write, consumers subscribe
- Append-only, messages never modified
- Consuming doesn't delete. Data stays until retention expires.
- Physically split into partitions distributed across brokers

### Interview answer

> "A topic is a logical category or stream of events in Kafka, such as `orders` or `payments`. Producers write to topics and consumers subscribe to them. Topics are append-only, so messages are added at the end and never modified, and consuming a message doesn't delete it. It stays until the retention period expires. Physically, a topic is split into partitions that are distributed across brokers."

### My questions

**Where is the data stored? Do I need to learn it now?**

On the **brokers' disks**, as ordinary files, not in a database. Each broker has a data folder (`log.dirs`), and **each partition gets its own folder**:

```
/var/kafka-logs/
 ├── orders-0/
 ├── orders-1/
 └── payments-0/
```

There's no folder called just `orders`, because the topic is only a name. For interviews: "Kafka stores data on the broker's disk as append-only log files, one folder per partition." Details are in Segments (2.4).

---

## 2.2 Partitions

### Explanation

A **partition** is a piece of a topic, and it's where messages are actually stored. Each partition is its own ordered, append-only log.

```
Topic "orders" (3 partitions)
Partition 0:  [msg] [msg] [msg] [msg]
Partition 1:  [msg] [msg]
Partition 2:  [msg] [msg] [msg]
```

Each message lives in **exactly one** partition.

**Analogy:** the "Office" WhatsApp group got too busy, so it's split into Office-A, B and C. Each message goes into one subgroup, and three people can handle messages at once.

**Why partitions:**

1. **Spread load across brokers**: one topic uses many machines.
2. **Parallel consumers**: in a group, each partition goes to one consumer. Partition count = max active consumers in a group.

**The most important rule: order is guaranteed only inside a partition, not across the whole topic.**

**How a message picks its partition:**

1. **With a key**: Kafka hashes the key (`hash(key) % number_of_partitions`). **Same key → always the same partition**, so related events stay in order.
2. **No key**: spread across partitions for balance (sticky partitioner in newer versions). Fine when order doesn't matter (clicks, logs).
3. **Partition given directly**: the producer chooses (rare).

**Hot partitions (data skew):** if one key gets far more messages than others, its partition gets overloaded. Choose keys that spread evenly (`orderId`, `userId`), not something like `country`.

**How many partitions?** More gives more parallelism, but too many costs files, memory and slower recovery. Base it on how many consumers you'll want at peak, plus some room. 3 to 12 is common for small and medium topics.

**Warning:** you can **increase** partitions but **not decrease** them. Increasing changes the key-to-partition mapping, which breaks ordering for existing keys. Choose carefully at the start.

**Replication is per partition:** each partition has one **leader** (handles reads and writes) and **followers** on other brokers (stay in sync, take over if the leader dies).

### Points to tell the interviewer

- Subset of a topic, an ordered, append-only log
- Distributed across brokers → high throughput, horizontal scaling
- In a consumer group, **each partition is consumed by only one consumer** (one consumer *can* read several partitions)
- Partition count caps a group's parallelism
- Ordering only within a partition
- Same key → hashed → same partition, so related messages stay in order
- No key → spread for balance
- Can increase but not decrease, and increasing changes key mapping

### Interview answer

> "A partition is a subset of a topic. A topic is divided into multiple partitions, and each partition is an ordered, append-only log. Partitions are distributed across multiple brokers, which gives us high throughput and horizontal scaling.
>
> Within a consumer group, each partition is consumed by only one consumer, so multiple consumers process data in parallel.
>
> Ordering is guaranteed only inside a partition, not across partitions. So to keep related messages in order, we give them the same key. Kafka hashes the key, and messages with the same key always go to the same partition. If there's no key, messages are spread across partitions to balance the load."

### Mistakes I made

- Said "**the topic** has a structure key value." Wrong: the **message** has a key, value, timestamp and headers. The topic is just a name.
- Said "there are 3 steps." Meant the **3 cases** for choosing a partition (with key, without key, chosen directly).
- Forgot to say partitions are **distributed across brokers**. That's half of the throughput story.
- Tangled the consumer-group sentence. Say: "Within a consumer group, **each partition is consumed by only one consumer**."
- Said "each message has a key." The key is **optional**. Say "each message **can have** a key."
- Forgot the word **hash**. Say "Kafka **hashes** the key."
- Repeated the ordering point twice. Say it **once**, right before the key part.

### Likely interview questions

- **Does Kafka guarantee message order?** → Only within a partition, not across a topic.
- **How do you keep all events for one user in order?** → Use the user ID as the key.
- **More consumers but no speed-up. Why?** → More consumers than partitions. The extras are idle.
- **Can you reduce the number of partitions?** → No, only increase, and increasing changes key mapping.

---

## 2.3 Offsets

### Explanation

An **offset** is a message's **position number inside a partition**, starting at 0. Like a line number in a notebook or a seat number on a train.

**Three rules:**

1. **Per partition.** Partition 0 and partition 1 both have an offset 3, and they're different messages. Full address of a message = **topic + partition + offset** (e.g. `orders / partition 1 / offset 3`).
2. **Only go up.**
3. **Never reused**, even after old messages are deleted.

**Tracking position (bookmark):** messages aren't deleted on read, so the consumer remembers where it got to. Each **consumer group has its own bookmark**, so groups don't affect each other.

**Committing offsets:** after processing, the consumer tells Kafka "done up to here." Kafka stores this in the internal topic **`__consumer_offsets`**. After a crash or restart, or when another consumer takes over, it continues from the last committed offset.

- The committed offset is the **next message to read**. Processed offset 2 → commit 3.
- **Auto commit:** every 5 seconds in the background. Easy, but a crash at the wrong moment can cause duplicates or skipped messages.
- **Manual commit:** commit after processing. More control, safer. (Details in the Consumers section.)

**Important positions:**

```
offset:   0    1    2    3    4    5    6    7
                       ↑                         ↑
              committed offset            log-end offset
                       |←─────── lag = 5 ───────→|
```

| Term | Meaning |
|---|---|
| Log-end offset | Where the next new message will go |
| Committed offset | Where the consumer group has finished up to |
| **Consumer lag** | Log-end offset − committed offset = how far behind |

Lag near 0 = keeping up. Lag growing = consumers too slow (add consumers/partitions or speed up processing). Lag is one of the most watched Kafka metrics.

**`auto.offset.reset`**: where a consumer starts when it has **no valid committed offset**:

| Value | Starts from |
|---|---|
| `latest` (default) | Only new messages from now |
| `earliest` | Oldest message still stored |
| `none` | Throws an error instead |

**Replaying:** move the bookmark back and reprocess (after a bug fix, or for a new service):

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group billing --topic orders \
  --reset-offsets --to-earliest --execute
```

You can reset to earliest, latest, a specific offset or a specific time. The group must be stopped while you do it.

### Points to tell the interviewer

- Unique, sequential ID per message **within a partition**. Starts at 0, only increases, never reused.
- Topic + partition + offset identifies a message.
- Consumers **commit** offsets. Stored in `__consumer_offsets`.
- Each consumer group has its own offsets. A restart resumes from the last commit.
- Lag = log-end offset − committed offset.
- Messages aren't deleted on read, so offsets can be reset to replay.

### Interview answer

> "An offset is a unique, sequential ID for each message within a partition. It starts at 0, only increases, and is never reused, so a message is identified by topic, partition and offset together. Consumers use offsets to track their position: after processing, they commit the offset, and Kafka stores it in the internal `__consumer_offsets` topic. Each consumer group has its own offsets, so if a consumer restarts, it resumes from the last committed offset. The difference between the log-end offset and the committed offset is consumer lag. And because messages aren't deleted on read, we can reset offsets to replay data."

### Likely interview questions

- **Is an offset unique across the topic?** → No, only within a partition.
- **Where are consumer offsets stored?** → The internal `__consumer_offsets` topic.
- **A consumer crashes and restarts. Where does it continue?** → From its last committed offset.
- **What is consumer lag, and why does it matter?** → Log-end offset minus committed offset. It shows whether consumers keep up.
- **Does a new consumer group read old messages?** → Depends on `auto.offset.reset`: `earliest` yes, `latest` no.

---

## 2.4 Segments (what's actually on disk)

### Explanation

**Partition = a folder** on the broker's disk, named `topic-partition`.

A partition can grow to hundreds of GB, so Kafka splits it into smaller files called **segments**. Like a long book split into chapters: book = partition, chapter = segment, page numbers = offsets. Or like office registers: when one is full, start a new one, and only the newest is open for writing.

**Naming:** each segment is named after the **first offset inside it**, padded with zeros to 20 digits. Ignore the zeros and read the number at the end.

Example: partition `orders-0` has 12,000 messages:

| File | Holds |
|---|---|
| `00000000000000000000.log` ("0.log") | offsets 0 – 4,999 |
| `00000000000000005000.log` ("5000.log") | offsets 5,000 – 9,999 |
| `00000000000000010000.log` ("10000.log") | offsets 10,000 – 11,999 (still growing) |

Each file ends just before the next one starts.

**Active segment:** only the newest segment gets new messages. Older ones are closed and only read.

**Rolling** (starting a new segment) happens when either:

| Setting | Default |
|---|---|
| `segment.bytes` | 1 GB |
| `segment.ms` | 7 days |

The new file is named after the next offset at that moment (e.g. `15000.log`).

**Three files per segment:**

| File | Holds | Purpose |
|---|---|---|
| `.log` | The actual messages (for that offset range of that partition) | The data |
| `.index` | Offset → byte position in `.log` | Jump to an offset quickly |
| `.timeindex` | Timestamp → offset | Find messages by time |

The `.index` is **sparse**: it only has an entry every few KB, not every offset. Kafka jumps to the nearest entry and reads forward a little. Like the index at the back of a textbook.

**How a consumer gets offset 7,200:**

The consumer doesn't search files. It only asks the broker. **The broker does the searching.**

1. Consumer gets its committed offset (7,200) from `__consumer_offsets`.
2. Consumer asks the leader broker: "`orders-0` from offset 7,200."
3. Broker checks the **file names**: which file starts at or before 7,200, with the biggest starting number? → `5000.log` (10000 is too far).
4. Broker checks **`5000.index`**: offset 7,000 is at byte 420,000 → jumps there, reads forward to 7,200.
5. Broker sends 7,200 onward in a batch. Consumer processes them and commits the new offset (e.g. 7,300).

```
Consumer: "I need orders-0 from offset 7,200"
     ▼
Broker: 1. file names  → 7,200 is between 5,000 and 10,000 → 5000.log
        2. 5000.index  → offset 7,000 at byte 420,000 → jump
        3. read forward → reach 7,200
        4. send 7,200, 7,201, 7,202 ...
     ▼
Consumer: process, commit 7,300
```

**Why segments:**

1. **Cheap deletion**: retention deletes whole old files, which is instant.
2. **Fast lookups**: file names plus indexes.
3. **Manageable file sizes.**

**Why Kafka is fast even on disk:**

1. **Sequential writes**: only appends to the end, never random jumps.
2. **OS page cache**: recent data is usually read from RAM.
3. **Zero-copy** (`sendfile`): data goes from file cache to network without copying through the app.
4. **Batching and compression.**

Lead with sequential writes + page cache.

### Points to tell the interviewer

- Each partition is a folder on the broker, split into **segment** files
- Each segment is named after its **first (base) offset**
- Only the **active segment** is written to. New segment at 1 GB or 7 days.
- Three files: `.log` (messages), `.index` (offset → byte position), `.timeindex` (timestamp → offset)
- Lookup: file names find the segment, `.index` finds the position
- Segments make **retention** cheap (delete whole files) and lookups fast

### Interview answer

> "Each topic has partitions, and each partition is stored as its own folder on the broker. Kafka splits each partition into smaller files called segments. Each segment is named after the first offset it contains, like `5000.log`, and only the newest segment, the active segment, receives new messages. When it reaches 1 GB or 7 days by default, Kafka starts a new one.
>
> Each segment has three files: the `.log` file holds the actual messages, the `.index` maps offsets to their byte position in the `.log` file, and the `.timeindex` maps timestamps to offsets.
>
> When a consumer asks the broker for, say, offset 7,000, the broker first checks the segment file names to find which file it's in. Since 7,000 is between 5,000 and 10,000, it's in `5000.log`. Instead of scanning the whole file, the broker uses the `.index` to jump close to the right position and reads from there, so lookups are fast.
>
> Segments also make retention efficient, because Kafka deletes old data by removing whole old segment files."

If asked why Kafka is fast on disk:

> "Writes are sequential appends to the active segment, reads are mostly served from the OS page cache, and Kafka uses zero-copy and batching."

### Mistakes I made

- Said **`.timestamp`**. The correct name is **`.timeindex`**.
- Called a segment a "tiny part." It can be 1 GB. Say "**smaller file**" or "**chunk**."
- Said `.log` stores "all the data of the event topic." It stores **one offset range of one partition**.
- Didn't say **how** the broker finds the segment: by the **file names** (each named after its first offset).
- Forgot the **active segment** and **why segments exist** (retention).

### My questions

**Is `orders-0` a partition or the topic name?**

Both together: **topic name + dash + partition number**. `orders` is the topic, and `orders-0`, `orders-1`, `orders-2` are its partition folders. People say "orders-1 is lagging" to mean partition 1 of `orders`. Topic names can have dashes too (`user-signups-0`). Kafka reads the number after the **last** dash as the partition.

**What are `0.log` and `5000.log`, and how does the consumer find its offset?**

The file name is the first offset in that file (`5000.log` starts at offset 5,000). The consumer only asks the broker for an offset. The broker uses the file names to pick the segment and the `.index` to jump inside it. (See the walkthrough above.)

### Likely interview questions

- **How does Kafka store messages on disk?** → A folder per partition, split into segments with `.log`, `.index`, `.timeindex`.
- **What is the active segment?** → The newest segment, the only one being written to.
- **How does Kafka find a message by offset quickly?** → File names show the segment, then the sparse `.index` gives the byte position.
- **Why is Kafka fast if it writes to disk?** → Sequential writes, page cache, zero-copy, batching and compression.
- **Why split a partition into segments?** → Cheap deletion for retention, faster lookups, manageable files.

---

## 2.5 Retention

### Explanation

**Retention** decides when old messages are removed. It's based on **age or size**, not on whether messages were consumed.

**Analogy:** CCTV in a shop keeps the last 30 days and wipes older footage automatically, whether or not anyone watched it.

Two policies, chosen with **`cleanup.policy`**:

### Policy 1: Delete (default)

| Setting | Default | Meaning |
|---|---|---|
| `retention.ms` | 7 days | Remove data older than this |
| `retention.bytes` | -1 (no limit) | Remove old data once **a partition** is bigger than this |

Whichever limit is hit first. `retention.bytes` is **per partition** (3 partitions × 10 GB ≈ 30 GB per topic).

Broker default: `log.retention.hours = 168` (7 days). Each topic can override it (e.g. `orders` 30 days, `click-events` 1 day, `audit-logs` 1 year).

**Deletion is per segment, not per message.** A closed segment is deleted when its **newest** message has expired (the whole file is expired).

```
0.log       newest: 10 days old  → DELETE whole file
5000.log    newest: 6 days old   → keep
10000.log   ACTIVE               → never deleted
```

The partition then starts at 5,000. Old offset numbers are never reused.

**Surprises:**

1. Messages can stay **longer** than the retention time, because they wait for the rest of their segment. Retention means "kept for **at least** this long."
2. The **active segment is never deleted.**
3. Kafka checks for expired segments every **5 minutes** by default, not every second.

**Slow consumers:** if a consumer is down longer than retention, its committed offset points to deleted data. `auto.offset.reset` decides where it restarts, and the missed messages are lost to it. **Keep retention longer than the longest expected consumer downtime.**

### Policy 2: Compact

Keeps **at least the latest message for every key** and removes older messages with the same key. For **current state**, not history.

**Analogy:** your phone's contact list keeps a friend's newest number, not every old one, and doesn't delete the contact just because it's old.

Before:

```
offset:  0        1         2        3       4
key:     user-1   user-2    user-1   user-3  user-1
value:   Delhi    Mumbai    Pune     Goa     Hyderabad
```

After:

```
offset:  1         3       4
key:     user-2    user-3  user-1
value:   Mumbai    Goa     Hyderabad
```

- Every key keeps its latest value
- **Offsets don't change**: gaps are left, and consumers just move to the next existing offset
- Order is kept

**Tombstone:** a message with a key and a **`null` value** deletes that key. It's kept for a while (`delete.retention.ms`, 24 hours by default) so consumers see it, then removed.

**Details:** compaction runs in the background (cleaner threads), and the active segment isn't compacted. So it guarantees **at least** the latest value per key, not **only** the latest.

**Used for:** `__consumer_offsets`, current state (users, products, settings), CDC (database table → Kafka, key = row ID), rebuilding caches.

### Both together

`cleanup.policy = compact,delete`: latest value per key, **and** drop anything older than the retention time.

| | Delete | Compact |
|---|---|---|
| Removes based on | Age / size | Older values of the same key |
| Keeps | Recent messages | Latest message per key |
| Needs a key? | No | **Yes** |
| Good for | Events (orders, clicks, logs) | State (profiles, settings, offsets) |
| Default? | **Yes** | No |

### Points to tell the interviewer

- Retention is independent of consumption
- Delete policy (default): `retention.ms` (7 days) or `retention.bytes` per partition
- Deletes **whole closed segments**. The active segment is never deleted.
- Compaction: latest value per key, offsets unchanged, gaps left
- Tombstone (null value) deletes a key
- Compaction is used for state, e.g. `__consumer_offsets`
- Policies can be combined

### Interview answer

> "Retention controls how long Kafka keeps data, and it's independent of whether messages have been consumed. There are two cleanup policies. The default is delete: Kafka removes data older than `retention.ms`, 7 days by default, or once a partition exceeds `retention.bytes`. Deletion happens per segment, so a closed segment is deleted once all its messages have expired, and the active segment is never deleted. The other policy is compaction, where Kafka keeps at least the latest value for each key and removes older ones. Offsets stay the same and gaps are left behind. A tombstone, a message with a null value, deletes a key. Compaction is used for state-like data, for example Kafka's own `__consumer_offsets` topic. Both policies can also be combined."

### My questions

**If a consumer is down longer than retention, can `earliest` get the old data back?**

No. **`earliest` gives the oldest data that still exists. Nothing can bring back data that retention already deleted.**

Example: retention 7 days, committed offset 2,000, consumer down 10 days. Offsets 0–4,999 were deleted, and 5,000–20,000 still exist.

| Setting | Starts from | Misses |
|---|---|---|
| `earliest` | 5,000 | 2,000–4,999 (deleted, unrecoverable) |
| `latest` | 20,001 | 2,000–20,000 (deleted **and** still-available) |
| `none` | Throws an error | Stops so a person can decide |

`earliest` is safer if losing data matters. `latest` is fine for live-only things like dashboards.

`auto.offset.reset` applies only when (1) the group is brand new, or (2) its committed offset no longer exists. Otherwise it's ignored.

**`auto.offset.reset` vs. resetting offsets manually:**

| | `auto.offset.reset` | Manual reset |
|---|---|---|
| What | Consumer setting | Command you run (`kafka-consumer-groups.sh --reset-offsets`) |
| When | Automatically, only when no valid offset exists | Whenever you decide (group must be stopped) |
| Used for | Starting point for new or lost positions | Deliberately replaying or skipping |

Both can only reach data that still exists.

**How to avoid losing data:** set retention longer than any expected downtime, monitor consumer lag with alerts, and copy important data elsewhere (S3, a database) for long-term needs.

**Interview answer:**

> "`auto.offset.reset` decides where a consumer starts when it has no valid committed offset, either because it's a new group or because its offset was deleted by retention. `earliest` starts from the oldest message still available, and `latest` starts from new messages only. Neither can recover data that retention has already deleted, so if a consumer is down longer than the retention period, those messages are lost to it. To prevent that, retention should be longer than any expected downtime, and consumer lag should be monitored."

### Likely interview questions

- **Does Kafka delete a message after it's consumed?** → No. Only when retention expires.
- **Default retention?** → 7 days, no size limit.
- **Why can a message stay longer than retention?** → Whole segments are deleted only when all their messages expire, and the active segment is never deleted.
- **Consumer offline longer than retention?** → Offsets point to deleted data, `auto.offset.reset` decides the restart point, and missed messages are lost.
- **What is log compaction, and when would you use it?** → Keep the latest value per key. For current state, CDC, `__consumer_offsets`.
- **What is a tombstone?** → A key with a `null` value, deletes that key in a compacted topic.

---

# Section 3: Producers

Five parts: how a producer sends a message, keys and partitioning, acks, retries/batching/compression, idempotent producers.

---

## 3.1 How a producer sends a message

### Explanation

A **producer** is any application that writes messages to Kafka. It's **not a separate server**. It's a **client library inside your app** (`KafkaProducer` in Java, and Go/Python/Node have their own). Your code calls `send()`, and the library does the rest.

**The journey:**

```
send(record)
   ▼
1. Serializer      → key and value to bytes
2. Partitioner     → choose the partition
3. Buffer          → add to the batch for that partition
4. Sender thread   → send the batch to the partition's leader broker
   ▼
5. Broker          → append to the log, replicate (acks), reply with offset or error
```

**Step 0, finding the brokers.** You give the producer a short list, **`bootstrap.servers`** (not every broker needed). It connects to one and fetches **metadata**: all brokers, topics, partitions and **who leads each partition**. It caches this and refreshes it. If a leader changes, it gets a "not the leader" error, refreshes, and retries. Like calling a company's reception: one number, and they tell you each department's extension.

**Step 1, the record:** topic (required), value (required), key (optional), partition (optional, rare), headers (optional), timestamp (auto if not set).

**Step 2, serializer.** Kafka only stores bytes, so `key.serializer` and `value.serializer` turn the key and value into bytes (String, JSON, Avro, Protobuf). The consumer uses a matching **deserializer**. Both sides must agree on the format.

**Step 3, partitioner.** Key → hash → same partition every time. No key → spread across partitions (sticky partitioner). Partition given → use it.

**Step 4, batching buffer (record accumulator).** The producer doesn't send each message immediately. It keeps an in-memory buffer with **one batch per partition**:

```
Buffer
 ├── orders-0 batch:  [msg][msg][msg]
 ├── orders-1 batch:  [msg]
 └── orders-2 batch:  [msg][msg]
```

A batch is sent when it's **full OR has waited long enough, whichever comes first**:

| Setting | Meaning | Default |
|---|---|---|
| `batch.size` | Batch is full | 16 KB |
| `linger.ms` | Batch has waited this long | 5 ms (0 before Kafka 4.0) |

Like a shared auto-rickshaw: it leaves when all seats are filled, or when the waiting time is up.

- **Busy app:** batches fill almost instantly and leave without waiting. Big batches, almost no delay.
- **Quiet app:** one message waits at most `linger.ms`, then goes alone.

The wait is **milliseconds**, not seconds.

Whole buffer limit: **`buffer.memory`** (32 MB). If it's full, `send()` waits, and after **`max.block.ms`** (60 s) it throws an error.

**Why batch:** 1,000 messages one by one = 1,000 network round trips. In 10 batches = 10. Batches also compress much better.

**Step 5, sender thread.** A background thread picks up ready batches, finds each partition's **leader broker** from the cached metadata, and **combines batches for the same broker into one request**:

```
orders-0  (leader: Broker 1) ─┐
payments-2 (leader: Broker 1) ─┴──> one request to Broker 1
orders-1  (leader: Broker 2) ────> one request to Broker 2
```

Because a separate thread sends, `send()` returns almost immediately.

**Step 6, broker.** The leader appends the batch to the partition's active segment, waits for replicas according to **`acks`**, and replies with **topic, partition, offset, timestamp**, or an **error**. Temporary errors (leader change, network blip) are **retried automatically**. Permanent ones (message too large) go back to your code.

**Three ways to send:**

1. **Fire and forget:** `producer.send(record);` Fastest, but you never know if it failed.
2. **Synchronous:** `producer.send(record).get();` Waits for each reply. Safe but slow, and loses the benefit of batching.
3. **Asynchronous with callback (most common):** continues immediately, and the callback handles success or error later.

```java
producer.send(record, (meta, error) -> {
    if (error != null) log.error("Failed to send", error);
    else log.info("partition {} offset {}", meta.partition(), meta.offset());
});
```

**Good habits:**

- Call **`flush()` / `close()`** before the app exits, or messages still in the buffer are lost.
- Create **one producer and reuse it**. It's thread-safe and expensive to create.

**Small complete example (Java):**

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
    ProducerRecord<String, String> record =
        new ProducerRecord<>("orders", "customer-42", "{\"orderId\":123,\"amount\":1499}");
    producer.send(record, (meta, error) -> {
        if (error != null) error.printStackTrace();
        else System.out.println("partition " + meta.partition() + ", offset " + meta.offset());
    });
}   // close() flushes the buffer
```

### Points to tell the interviewer

- Producer = **client library** in the app, not a server
- Connects via **`bootstrap.servers`**, fetches **metadata**, caches the **leader of each partition**
- `send()` → **serialize** → **partitioner** (hash of the key, or spread if no key) → **batch per partition** in memory
- **Sender thread** sends when **`batch.size` is full OR `linger.ms` expires**, whichever first
- Broker **appends**, **replicates per `acks`**, replies with **partition + offset** or an **error** (retried if temporary)
- `send()` is **asynchronous**: use a **callback**

### Interview answer

> "A producer is a client library in our application that writes records to Kafka. First, it connects using `bootstrap.servers`, fetches the cluster metadata, and caches the leader broker for each partition.
>
> When we call `send()`, the record is serialized into bytes. Then the partitioner picks a partition: if there's a key, it hashes the key, and if there's no key, records are spread across partitions to balance the load. The record is then added to an in-memory batch for that partition.
>
> A background sender thread sends the batch to the leader broker when the batch is full (`batch.size`) or when `linger.ms` expires, whichever comes first.
>
> The broker appends the batch to the partition log, replicates it according to the `acks` setting, and replies with the partition and offset, or an error, which the producer can retry. Since `send()` is asynchronous, we usually handle the result with a callback."

### Mistakes I made

- Said "**browser** is a client library." Slip: it's the **producer**, and it's a **client library**, not a client application.
- Said "using the **hash key**." Say "**hashes the key**." The key is hashed, there's no "hash key."
- Said no key means "according to **availability**." Wrong: no key means **spread across partitions to balance the load**.
- Said batch is sent when `batch.size` is full **and** `linger.ms`. It's **OR**, whichever comes first.
- Said "SCK" / "acknowledge setting." The setting is **`acks`**.
- Stopped at "replicates." Finish with: broker **replies with partition and offset or an error**, producer **retries**, and `send()` is **async with a callback**.

### My questions

**Does the message wait and go in a batch instead of going straight to the partition?**

Yes. It goes into an in-memory batch for its partition first, and the **background sender thread** sends batches to the leader broker. But the wait is tiny: a batch leaves when it's **full or after `linger.ms` (5 ms), whichever first**. A busy app fills batches almost instantly, so there's practically no delay. A quiet app adds at most 5 ms.

**We send to a topic, so how is the partition decided before batching?**

You only name the topic, but the **partitioner inside the producer library** (in your app, not in Kafka) picks the partition **before** batching. Order: **serialize → choose partition → batch → send**. It has to come first because:

1. **Batches are per partition.** You can't put a message in the right pile without knowing its partition.
2. **The partition decides the broker.** Each partition's leader may be on a different broker.
3. **The broker doesn't choose.** The request already says "topic `orders`, partition 1, here are the messages," and the broker just appends.

Analogy: a courier counter decides which branch office a parcel goes to (by the customer ID rule) before putting it in that branch's pile, and the pile leaves in that branch's van.

### Likely interview questions

- **Does the producer send each message immediately?** → No. It batches per partition and sends when `batch.size` fills or `linger.ms` passes, whichever first.
- **How does the producer know which broker to send to?** → It fetches metadata via `bootstrap.servers` and sends to the leader of the chosen partition.
- **Is `send()` synchronous or asynchronous?** → Asynchronous. It returns a future. `.get()` makes it synchronous, and a callback handles the result without blocking.
- **What does a serializer do?** → Converts key and value to bytes, since Kafka only stores bytes. The consumer needs a matching deserializer.
- **Who decides the partition, the producer or the broker?** → The producer's partitioner, before batching. The broker just appends.
- **What happens if the app exits without calling `close()`?** → Messages still in the buffer are lost.
- **Should you create a producer per message?** → No. Producers are thread-safe and expensive to create, so reuse one.

---

## 3.2 Keys and partitioning

### Explanation

**Recap:** key given → hash → same partition every time. No key → spread for balance. Partition given → used directly. Ordering is only within a partition, so related messages need the same key.

**How a key becomes a partition (default partitioner):**

```
partition = murmur2(key bytes) → make positive → % number of partitions
```

- **murmur2** is a fast hash function. It hashes the key's **bytes** (after serialization).
- `%` (modulo) = remainder after dividing, so the result is always 0 to N−1.
- Same key → same partition, **as long as the partition count stays the same**.
- **Adding partitions moves keys** (`% 3` ≠ `% 4`), so ordering across that change breaks.
- All producers must **serialize keys the same way**. The string `"42"` and the number `42` are different bytes and can land in different partitions.

**No key: the sticky partitioner.** Old Kafka (before 2.4) used round-robin, one message per partition in turn, which made lots of tiny batches. Newer Kafka **sticks** to one partition until its batch is sent, then switches. Bigger batches, better throughput, and the load still evens out over time. Since 3.3 it also sends less to slow brokers. **No ordering** between keyless messages.

**Choosing a good key. The key decides ordering and load balance at the same time.**

Rule 1: use the thing whose events **must stay in order**.

| Topic | Good key | Why |
|---|---|---|
| `orders` | `orderId` | placed → paid → shipped in order per order |
| `payments` | `accountId` | debits/credits in order per account |
| `user-activity` | `userId` | one user's actions in sequence |
| `click-events` | no key | order doesn't matter, maximize balance |

Rule 2: the key needs **many distinct values, evenly used** (high **cardinality**).

| Bad key | Problem |
|---|---|
| `country` | few values, one may dominate → hot partition |
| `status` | 3 values → only 3 partitions ever used |
| `isPremium` | 2 partitions ever used |

If a topic has 12 partitions but the key has 3 values, 9 partitions stay empty and only 3 consumers can ever work.

Rule 3: watch out for one **huge key** (one customer sending 50% of traffic) → **hot partition / data skew**. Fixes: a **finer key** (`customerId + orderId`, order per order instead of per customer), or **split the key** (`customer-42-0`, `-1`, …), losing ordering across the pieces. Trade-off: the wider the ordering you need, the less you can spread the load.

**Custom partitioner:** `partitioner.class`, e.g. VIP customers to a dedicated partition. Rarely needed.

**Trap: retries can reorder messages.** With several batches in flight to one partition, if batch A fails and batch B succeeds, then A's retry lands after B. The **idempotent producer** (default since Kafka 3.0) prevents this. See 3.5.

**Compacted topics need a key**, since compaction keeps the latest value per key. Keyless messages can't be written to a compacted topic.

### Points to tell the interviewer

- Default partitioner **hashes the serialized key with murmur2**, **modulo** the partition count
- Same key → same partition **as long as the partition count stays the same**. Adding partitions changes the mapping.
- Why it matters: **ordering is only within a partition**, so the same key keeps related events in order
- No key → **sticky partitioner**: fills one partition's batch, then switches. Balanced, **no ordering**.
- Good key: the entity that needs ordering (`orderId`, `accountId`), with **many distinct, evenly used values**
- Avoid **low-cardinality** keys (`status`, `country`) → **hot partitions**
- Bonus: retries can reorder messages unless the **idempotent producer** is on (default in recent versions)

### Interview answer

> "For a keyed message, the default partitioner hashes the serialized key with murmur2 and takes it modulo the number of partitions. So the same key always goes to the same partition, as long as the partition count stays the same. Adding partitions changes that mapping.
>
> This matters because ordering is only guaranteed within a partition, so using the same key keeps related events in order.
>
> Without a key, Kafka uses the sticky partitioner. It fills a batch for one partition, then switches to another, so the load is balanced, but there's no ordering guarantee.
>
> So we need to choose the right key: the entity whose events must stay in order, like `orderId` or `accountId`, with many distinct values so the load is spread evenly. We should avoid low-cardinality keys like `status` or `country`, because they cause hot partitions."

Bonus line: "Retries can also reorder messages unless the idempotent producer is enabled, which is the default in recent versions."

### Mistakes I made

- Said "**movement2**." It's **murmur2**.
- Said "**module**." It's **modulo**.
- Said "low **coordinate** key." It's **low-cardinality** key (cardinality = how many different values).
- Said "until the partition count will **decrease**." Partitions can't be decreased. Say "as long as the partition count **stays the same**," then separately "adding partitions changes the mapping."
- Said "so the load is **guaranteed**." Say the load is **spread evenly**.
- Described the sticky partitioner vaguely. Say: it **fills a batch for one partition, then switches**.
- Dropped "**no ordering**" for keyless messages on the second try. Keep it.
- Didn't say **why** the same key matters: ordering is only within a partition.
- Didn't give an **example of a bad key** (`status`, `country`).
- Tip: when restarting mid-answer, **slow down** and pause between points instead of rushing.

### Likely interview questions

- **How does Kafka decide which partition a keyed message goes to?** → murmur2 hash of the key bytes, modulo the number of partitions.
- **What happens to key ordering if you add partitions?** → The mapping changes, so a key can move partitions, and ordering across the change is lost.
- **What does Kafka do with messages that have no key?** → The sticky partitioner fills one partition's batch, then switches. Balanced, but no ordering.
- **How would you choose a partition key for an orders topic?** → `orderId` (or `customerId` if order per customer is needed), with many distinct, evenly used values.
- **Why is `status` a bad key?** → Few values, so few partitions get used: hot partitions and limited consumers.
- **One customer sends half the traffic. What do you do?** → Hot partition. Use a finer key or split that key, accepting some loss of ordering.
- **Can ordering break even with the same key?** → Yes, with retries and multiple in-flight requests, unless the idempotent producer is enabled.

---

## 3.3 Acknowledgements (acks)

### Explanation

**Ack** = acknowledgement: the broker telling the producer "got it, your message is saved." The **`acks`** producer setting answers: **how many copies must be safely written before the producer hears "ok"?**

Courier analogy:

- **acks=0:** drop the parcel in a post box and walk away. No idea if it arrived.
- **acks=1:** the office signs a receipt, but if it burns down that night before sending copies anywhere, the parcel is gone.
- **acks=all:** you only get the receipt once copies are stored at other branches too. Safer, a bit slower.

**Reminder:** each partition has one **leader** and some **followers**. The producer writes to the leader, and followers copy. The **ISR** (in-sync replicas) is the set of copies that are fully caught up, including the leader.

**`acks=0`: don't wait.**

- No reply expected. Treated as sent the moment it goes out.
- Fastest. **Can lose data silently**, and retries don't help because failures are never seen.
- Use for metrics or sampled logs.

**`acks=1`: leader only.**

- Leader writes to its own log and replies "ok" without waiting for followers.
- Fast, and most failures are reported.
- **Danger case:** the leader **acknowledges, then crashes before followers copy** → a follower becomes leader without the message → **lost, even though the producer got a success**.
- (If the leader fails *while* writing, there's no "ok", so the producer gets an error and retries. That's not the loss case.)

**`acks=all` (= `-1`): all in-sync replicas.**

- Leader waits until **every replica in the ISR** has the message, then replies.
- Safest, slightly slower (usually a few ms in a healthy cluster).
- **Default since Kafka 3.0** (was `acks=1` before).

**The catch: "all" means all *in-sync* replicas.** If followers fall behind or die, they drop out of the ISR. If the ISR shrinks to just the leader, `acks=all` waits only for the leader, so it's **no safer than `acks=1`**.

**`min.insync.replicas`** (a **topic/broker** setting, not producer) fixes this: accept an `acks=all` write only if **at least this many** replicas are in sync. Otherwise **reject** it.

Standard setup:

```
replication.factor  = 3
min.insync.replicas = 2
acks                = all
```

| Situation | ISR size | Result |
|---|---|---|
| All healthy | 3 | Writes succeed, on 3 brokers |
| One broker down | 2 | Writes still succeed, on 2 brokers |
| Two brokers down | 1 | Writes **rejected**: `NotEnoughReplicas` |

Rejecting is deliberate: Kafka would rather stop writes than accept data it can only keep one copy of. `min.insync.replicas` **only applies with `acks=all`**.

| | `acks=0` | `acks=1` | `acks=all` |
|---|---|---|---|
| Waits for | Nothing | Leader only | All in-sync replicas |
| Speed | Fastest | Fast | A bit slower |
| Data loss? | Yes, silently | Yes, if leader dies before copying | No, with `min.insync.replicas ≥ 2` |
| Sees failures? | No | Most | Yes |
| Use | Metrics, sampled logs | Less critical data | Orders, payments (**default**) |

Trade-off: **more acknowledgements = more durability, more latency.**

**Commonly mixed up:**

1. `acks` is a **producer** setting. `min.insync.replicas` is a **topic/broker** setting.
2. `acks` doesn't affect consumers directly, but consumers only see messages copied by all in-sync replicas (up to the **high watermark**, covered in Replication).
3. `acks=all` is usually only slightly slower in practice, since followers copy continuously and batching hides the wait.
4. `acks=all` prevents **loss**, not **duplicates**. Duplicates come from retries after a lost "ok", which is the **idempotent producer's** job (3.5).

### Points to tell the interviewer

- `acks` = **producer** setting: how many replicas must acknowledge before the producer gets success
- `acks=0`: no waiting, fastest, **can lose data silently**
- `acks=1`: leader only. If the leader **acknowledges then fails** before followers copy → lost **even though the producer got success**
- `acks=all`: all **in-sync** replicas, **default since 3.0**
- "All" = all in the ISR. If the ISR shrinks to the leader, it's **no safer than `acks=1`**
- Pair with the **topic** setting **`min.insync.replicas`**
- Standard: **RF 3, `min.insync.replicas` 2, `acks=all`** → tolerates one broker failure. Two down → writes rejected with **`NotEnoughReplicas`**
- Bonus: trade-off is durability vs. latency, and acks prevents loss, not duplicates

### Interview answer

> "`acks` is a producer setting that controls how many replicas must acknowledge a write before the producer gets a success.
>
> With `acks=0`, the producer doesn't wait for anyone. It's the fastest, but data can be lost silently.
>
> With `acks=1`, the producer waits only for the leader to write the data, not the other replicas. So if the leader acknowledges and then fails before the followers copy it, the message is lost, even though the producer got a success.
>
> With `acks=all`, the default since Kafka 3.0, the leader waits until all in-sync replicas have copied the message. But 'all' means all in the ISR, so if the ISR shrinks to just the leader, it's no safer than `acks=1`. That's why we pair it with the topic setting `min.insync.replicas`.
>
> The standard setup is replication factor 3, `min.insync.replicas` 2 and `acks=all`. That tolerates one broker failure without losing data. If two brokers fail, Kafka rejects writes with a `NotEnoughReplicas` error rather than risk losing data."

### Mistakes I made

- Said acks=1 loses data if the leader fails **while writing**. Wrong: then there's no "ok" and the producer retries. Loss happens when the leader **acknowledges and then fails** before followers copy it, **even though the producer got a success**.
- Said the setup is "**acknowledge 2**." It's **`acks=all`** (`acks=2` isn't valid).
- Said "**production** setting." It's a **producer** setting.
- Said "acknowledge 0/1/all." Say "**acks** equals 0/1/all."
- Said with acks=0 data "**will** be lost." Say it "**can** be lost **silently**."
- Said "**now** safer." Meant "**no** safer than `acks=1`."
- Said "minimum sync replica." Say "**min in-sync replicas**."
- Said "tolerance local failure." Say "**tolerates one broker failure**."
- Said "error is skin lock." It's **`NotEnoughReplicas`**.
- Forgot to say **default since Kafka 3.0** and the **durability vs. latency** trade-off.

### Likely interview questions

- **What are the values of `acks`, and what's the trade-off?** → 0, 1, all. More acknowledgements = more durability, more latency.
- **Can you lose data with `acks=1`?** → Yes, if the leader acknowledges and then fails before followers copy the message.
- **Does `acks=all` mean all replicas?** → No, all in-sync replicas. If the ISR shrinks to the leader, it's no safer than `acks=1`.
- **What does `min.insync.replicas` do?** → Minimum ISR size for `acks=all` writes. Below it, writes fail with `NotEnoughReplicas`.
- **What's a safe production configuration?** → RF 3, `min.insync.replicas` 2, `acks=all`.
- **RF 3, `min.insync.replicas` 2, two brokers go down. What happens?** → Writes are rejected to protect against loss. Existing data can still be read from the remaining replica.
- **Does `acks=all` prevent duplicates?** → No, it prevents loss. Duplicates are handled by the idempotent producer.
- **What's the default `acks`?** → `all` since Kafka 3.0. It was `1` before.

---

## 3.4 Retries, batching and compression

### Explanation

Three producer features: **retries** (reliability), **batching** and **compression** (speed and efficiency).

#### Retries

Sends sometimes fail for **temporary** reasons (leader changed, network blip, timeout, `NotEnoughReplicas` for a moment). The producer **waits and retries automatically**.

| Kind | Examples | Producer does |
|---|---|---|
| **Retriable** (temporary) | Leader changed, timeout, `NotEnoughReplicas` | Retries automatically |
| **Non-retriable** (permanent) | Message too large, serialization failed, not authorized | Fails immediately to the callback |

| Setting | Meaning | Default |
|---|---|---|
| `retries` | Max retries | Practically unlimited (2,147,483,647) |
| `retry.backoff.ms` | Wait between retries | 100 ms (grows up to `retry.backoff.max.ms`, 1 s) |
| `request.timeout.ms` | Wait for **one** broker reply | 30 s |
| **`delivery.timeout.ms`** | **Total** time from `send()` to success/failure | **120 s** |

**`delivery.timeout.ms` is the real limit.** It covers waiting in the buffer, every attempt and every backoff. Think "how long am I willing to keep trying?" and leave `retries` alone.

**Retries cause two problems:**

1. **Duplicates:** the write succeeds but the "ok" is lost, so the producer resends → the message is written twice (**at-least-once**).
2. **Reordering:** with several requests in flight (`max.in.flight.requests.per.connection`, default 5), a retried batch can land after a later one.

**Fix for both: the idempotent producer** (default since 3.0, see 3.5). Without it, the old workaround for ordering is `max.in.flight.requests.per.connection=1` (slow).

**Don't re-send manually from the callback.** Your resend is a new message, so it can't be de-duplicated and may land out of order. Let built-in retries handle temporary errors, and use the callback for **final** failures (log, store, alert).

#### Batching (tuning)

Batch per partition, sent when `batch.size` (16 KB) is full or `linger.ms` (5 ms) passes, whichever first.

**Trade-off:** bigger batches / longer wait = **higher throughput, higher latency**. Smaller / no wait = lower latency, lower throughput.

| Goal | `linger.ms` | `batch.size` |
|---|---|---|
| High throughput (logs, analytics) | 10–100 ms | 64 KB – 1 MB |
| Low latency (alerts, user actions) | 0–5 ms | 16 KB |
| Most apps | 5 ms | 16–64 KB |

Details:

- `batch.size` is a **maximum, not a target**. Half-empty batches still go at `linger.ms`.
- `batch.size` is **per partition**. Total memory is capped by **`buffer.memory`** (32 MB).
- A message bigger than `batch.size` is still sent, alone in its batch.
- **`max.request.size`** (producer, 1 MB) and **`message.max.bytes`** (broker, ~1 MB) limit message size. Too big → "**record too large**," **non-retriable**. Store big files elsewhere (S3) and send a reference.

#### Compression

The producer **compresses each batch**: less network, less disk, often higher throughput, at a small CPU cost on producer and consumer.

**Works best with batching:** compression finds repeated patterns, and a batch of similar JSON messages repeats field names and values a lot, often shrinking to a quarter or less. Already-compressed data (images, video, zip) won't shrink.

```
Producer: compresses batch → Broker: stores it compressed as-is → Consumer: decompresses
```

The broker doesn't recompress unless the topic's `compression.type` differs from the producer's (topic default is `producer` = keep as sent).

| `compression.type` | Compression | CPU | Notes |
|---|---|---|---|
| `none` | — | — | **Default** |
| `gzip` | Very good | High | Slow, older setups |
| `snappy` | OK | Low | Fast |
| `lz4` | OK | Very low | **Great default** |
| `zstd` | Very good | Medium | **Best for saving network/disk** |

**Reliable, high-throughput config:**

```properties
acks=all
enable.idempotence=true
delivery.timeout.ms=120000
linger.ms=20
batch.size=65536
compression.type=lz4
```

**Low-latency config:**

```properties
acks=all
linger.ms=0
compression.type=lz4
```

### Points to tell the interviewer

- **Retriable** errors retried automatically, **non-retriable** fail straight away
- `retries` effectively unlimited. The real limit is **`delivery.timeout.ms`** (2 min total)
- Retries can cause **duplicates** (lost ack) and **reordering** (multiple in-flight requests). The **idempotent producer** fixes both.
- Batching: **`batch.size` OR `linger.ms`**. Larger values = more throughput, more latency
- `batch.size` is a **max per partition**. Large messages hit `max.request.size` (1 MB)
- Compression: **`compression.type`** compresses **whole batches**, the broker stores it compressed, the consumer decompresses
- Saves network and disk for a little CPU. **lz4** for speed, **zstd** for size

### Interview answer

> "For retries, the producer automatically retries temporary errors like leader changes or timeouts, while permanent ones like 'record too large' fail straight away. In recent versions `retries` is effectively unlimited, and the real limit is `delivery.timeout.ms`, two minutes by default, which covers the whole time from `send()` to success or failure. Retries can cause duplicates, when a write succeeds but the acknowledgement is lost, and reordering when multiple requests are in flight. The idempotent producer, enabled by default since Kafka 3.0, prevents both.
>
> For batching, records are grouped per partition and sent when `batch.size` fills or `linger.ms` expires. Increasing them improves throughput at the cost of a little latency.
>
> And compression, set with `compression.type`, compresses each batch on the producer. The broker stores it compressed and the consumer decompresses it, which saves network and disk at a small CPU cost. Bigger batches compress better, and `lz4` or `zstd` are the usual choices."

### Likely interview questions

- **What happens when a producer send fails?** → Retriable errors are retried until `delivery.timeout.ms`. Non-retriable errors fail immediately to the callback.
- **Difference between `retries` and `delivery.timeout.ms`?** → `retries` is a count (effectively unlimited). `delivery.timeout.ms` is the total time limit that really decides when to give up.
- **How can retries cause duplicates?** → The write succeeds but the ack is lost, so the producer resends.
- **How can retries break ordering, and how do you prevent it?** → A retried batch lands after a later in-flight one. Fix: idempotent producer, or `max.in.flight.requests.per.connection=1` without it.
- **How do `linger.ms` and `batch.size` affect performance?** → Higher values give bigger batches: more throughput, more latency.
- **Which compression types exist, and which would you pick?** → none, gzip, snappy, lz4, zstd. lz4 for speed, zstd for size.
- **Where is a batch decompressed?** → On the consumer. The broker stores it compressed unless the topic's compression type differs.
- **Why does compression work better with batching?** → More repeated patterns in a batch of similar messages than in one message.
- **What happens with a 5 MB message on default settings?** → "Record too large" (limit ~1 MB), non-retriable. Store it elsewhere and send a reference.

---

## 3.5 Idempotent producers

### Explanation

**The problem:** retries cause **duplicates** (write succeeds, "ok" lost, producer resends) and **reordering** (batch A fails, B succeeds, A's retry lands after B). On `payments`, a duplicate could mean charging a customer twice.

**Idempotent** = doing it many times has the same effect as doing it once. Like a lift button: five presses still call one lift. An **idempotent producer** makes retries write each message **once, in order**, within a partition.

**How it works:**

1. When the producer **starts**, the broker gives it a unique **Producer ID (PID)**.
2. The producer attaches a **sequence number** to every batch, counted **separately per partition** (0, 1, 2, …).
3. The **broker** remembers the **last sequence** written for each producer and partition, and checks every incoming batch:

| Incoming seq | Meaning | Broker does |
|---|---|---|
| **new = last + 1** | Next in line | **Writes it** |
| **new ≤ last** | Already have it → **duplicate** (retry) | **Skips it**, still replies "ok" |
| **new > last + 1** | Something missing → **gap** | **Rejects it** (`OutOfOrderSequence`), producer resends in order |

Memory trick: **one more, write it. Seen it, skip it. Too far ahead, reject it.**

Example, broker's last seq = 7: seq 8 → write. seq 7 or 5 → duplicate, skip. seq 10 → gap, reject.

Like numbered tokens at a bank counter: token 7 twice → already served. Token 9 before 8 → "wait, 8 first."

**Turning it on:** `enable.idempotence=true`, **default since Kafka 3.0**. It requires:

| Setting | Value | Why |
|---|---|---|
| `acks` | `all` | Message must be safely stored before it counts |
| `retries` | > 0 | The point is safe retries |
| `max.in.flight.requests.per.connection` | **≤ 5** | Broker remembers the last 5 batches per producer and partition |

**Trap:** an incompatible setting like `acks=1` **silently disables** idempotence if you didn't set `enable.idempotence` yourself. If you set it to `true` explicitly with `acks=1`, the producer refuses to start. So set it explicitly if you rely on it.

Cost: almost none, and you keep ordering **and** up to 5 in-flight requests (much better than the old `max.in.flight=1`).

**What it does NOT protect against:**

1. **Producer restarts:** a new PID, sequences restart at 0, so re-sent messages can be duplicated.
2. **Your own code sending twice** (double-click "Pay," resending from the callback): two separate messages, both written.
3. **Across partitions/topics:** guarantees are per partition, with no all-or-nothing multi-partition writes.
4. **Consumer side:** a consumer can still process a message twice (crash after processing, before committing).

**What covers those gaps:**

| Problem | Fix |
|---|---|
| Producer restarts, multi-partition writes | **Transactions** with a `transactional.id` **on the producer** (Section 10) |
| Duplicates from your own code, or consumer reprocessing | **Idempotent processing in the consumer**: store a unique **event ID** in the database and skip already-handled ones |

**Delivery guarantees:**

| Guarantee | Meaning | Producer settings |
|---|---|---|
| At-most-once | Never duplicated, may be lost | `acks=0` or no retries |
| At-least-once | Never lost, may be duplicated | `acks=all` + retries, no idempotence |
| Exactly-once (producer side) | Never lost, never duplicated per partition | `acks=all` + retries + idempotence |

End-to-end exactly-once (read → process → write, across restarts) needs transactions (Section 10).

### Points to tell the interviewer

- Retries **don't create duplicates or reorder** messages **within a partition**
- When the producer **starts**, the broker assigns a **PID**
- Producer attaches a **sequence number per batch per partition**. The **broker** tracks the last one.
- **last + 1** → write. **Already seen** → duplicate, skip but ack. **Gap** → reject, resend in order.
- **Default since 3.0**. Needs **`acks=all`**, **retries**, **`max.in.flight` ≤ 5**
- Limits: **per partition, per producer session** (restart = new PID). Doesn't catch the **app's own duplicate sends**.
- Fixes: **transactions** (`transactional.id`) for restarts, **unique event ID** check in the consumer

### Interview answer

> "An idempotent producer guarantees that retries don't create duplicate messages or reorder messages within a partition.
>
> When the producer starts, the broker gives it a unique producer ID, the PID. The producer then attaches a sequence number to every batch it sends to each partition, and the broker tracks the last sequence number for each producer and partition.
>
> When a batch arrives, the broker compares the numbers. If it's the last sequence plus one, it's new, so it's written. If the broker has already seen that sequence, it's a duplicate. That happens when the message was written but the 'ok' was lost and the producer retried. So the broker doesn't write it again, but still replies 'ok.' If there's a gap, it's rejected, so the producer resends in the right order. That's how reordering is prevented.
>
> It's enabled by default since Kafka 3.0 and needs `acks=all`, retries, and at most five in-flight requests.
>
> The guarantee only lasts for one producer session, because a restarted producer gets a new PID. It also doesn't catch duplicates that our own code sends. For restarts we use transactions with a `transactional.id`, and on the consumer side we make processing idempotent by storing a unique event ID in the database and skipping events we've already handled."

### Mistakes I made

- **Mixed up the three rules.** Said "last sequence **greater than** current → mismatch, reject." Wrong: that's a **duplicate** (skip, but ack). The gap case is **new > last + 1**. Use the table: one more → write, seen → skip, too far ahead → reject.
- Said the broker gives the PID "when the producer is **restarted**." It's when the producer **starts**, and every restart gets a **new** PID.
- Said "the **producer** will check" and "batch coming **to the producer**." The **broker** checks, and batches arrive **at the broker**.
- Said the duplicate happens "when the message gets **consumed**." It happens when the message was **written** but the **"ok" was lost** and the producer retried.
- Said rejecting "will **cause** the reordering." Rejecting a gap **prevents** reordering.
- Said "if **consumers** again send some files." It's the **producer retrying batches**.
- Said "add a **transaction ID** on the **consumer** side." Two different things: **`transactional.id` on the producer** (restarts) and a **unique event ID** checked in the consumer's database (own-code or consumer duplicates).
- Forgot: **default since 3.0**, and the requirements **`acks=all`, retries, `max.in.flight` ≤ 5**.

### My questions

**What is `max.in.flight.requests.per.connection`? Does it mean duplicates are only checked for 5 requests?**

- **Message** → **batch** (messages for one partition) → **request** (one network call to **one broker**, carrying one or more batches). Not files.
- **In flight** = sent, **no reply yet**.
- `=5` means up to **5 unanswered requests per broker** at once. The 6th waits. It's for **throughput**: keep sending without waiting for every reply.
- Waiter analogy: with 1, the waiter waits at the kitchen for "got it" before each new slip. With 5, they drop up to 5 slips before needing a confirmation.
- **Without idempotence**, more than 1 can **reorder** (a retried batch lands after a later one). The old fix was setting it to 1, which is slow.
- **Duplicates are not "only checked for 5."** Every batch is checked. The 5 is about memory: the broker **remembers the last 5 batches** per producer and partition. Since at most 5 can be unanswered, **any retry is always one of the last 5**, which the broker still remembers. That's why idempotence requires **≤ 5**.

> "`max.in.flight.requests.per.connection` is the maximum number of produce requests the producer can send to a single broker without having received a response. More than one improves throughput, but without idempotence a retried request can land after a later one and break ordering, which is why the old workaround was setting it to 1. With idempotence it can be up to 5, the default, because the broker keeps the sequence state of the last five batches per producer and partition, so any retry can be recognized as a duplicate or an out-of-order batch."

### Likely interview questions

- **What is an idempotent producer?** → A producer whose retries never cause duplicates or reordering within a partition.
- **How does Kafka detect duplicates from a producer?** → Producer ID plus a per-partition sequence number. The broker skips sequences it has already written.
- **What settings does idempotence require?** → `acks=all`, retries > 0, `max.in.flight.requests.per.connection` ≤ 5.
- **Is it on by default?** → Yes since Kafka 3.0, unless incompatible settings like `acks=1` silently disable it.
- **Does it give exactly-once across a producer restart?** → No. A restart gets a new PID. Transactions with a `transactional.id` are needed.
- **My code calls `send()` twice for the same order. Will Kafka remove the duplicate?** → No. Handle it in the application with a unique event ID.
- **At-most-once vs. at-least-once vs. exactly-once?** → May lose, never duplicate / never lose, may duplicate / never lose, never duplicate.
- **Why can idempotence allow up to 5 in-flight requests and still keep order?** → Sequence numbers let the broker reject gaps, so out-of-order batches are resent in order.
- **What does `max.in.flight.requests.per.connection` mean?** → Max unanswered produce requests to one broker at a time. Default 5. More gives throughput, and ≤ 5 is required for idempotence.

---

# Section 4: Consumers

Five parts: how a consumer reads messages, consumer groups and partition assignment, committing offsets, rebalancing, delivery guarantees on the consumer side.

---

## 4.1 How a consumer reads messages

### Explanation

A **consumer** is any application that reads from Kafka. Like the producer, it's a **client library in your app** (`KafkaConsumer` in Java), not a server.

**Pull, not push.** Push = server sends whenever it has data (WhatsApp notifications). Pull = client asks when it's ready (checking your letterbox). **Kafka consumers pull.**

Why pull:

1. The consumer **controls its own speed** and is never flooded.
2. **Efficient batching**: "give me everything up to 1 MB."
3. **Easy replay**: the consumer chooses the offset.

Downside: asking when nothing is new. Fixed by **long polling**: the broker holds the request open briefly and replies as soon as data arrives.

**Pull vs. poll:** **pull** is the model, and **`poll()`** is the method called in the loop. ("Pooling" is a different word.)

**The journey:**

```
1. Connect via bootstrap.servers, fetch metadata
2. Join a consumer group (group.id), get partitions assigned by the group coordinator
3. Starting offset: last committed offset from __consumer_offsets, or auto.offset.reset
4. Poll loop: fetch → deserialize → process → commit → repeat
```

- **Group coordinator:** one broker manages each group and assigns partitions. **Each partition goes to only one consumer in the group** (a consumer can have several).
- **`poll()`** sends **fetch requests** to the **leader** of each assigned partition ("`orders-0` from offset 1,200"), gets a batch of records, and **deserializes** them (the reverse of the producer's serializer).

```
while (running) {
    records = poll()
    for each record: process(record)
    commit offsets
}
```

**Example (Java):**

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "billing-service");
props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
props.put("auto.offset.reset", "earliest");

try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
    consumer.subscribe(List.of("orders"));
    while (true) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> r : records) {
            System.out.printf("partition %d, offset %d, key %s, value %s%n",
                    r.partition(), r.offset(), r.key(), r.value());
        }
    }
}
```

`poll(Duration.ofMillis(500))` = wait up to 500 ms for records, and return sooner if some arrive.

**Fetch settings:**

| Setting | Meaning | Default |
|---|---|---|
| `fetch.min.bytes` | Broker waits for at least this much data | 1 byte |
| `fetch.max.wait.ms` | …but no longer than this (**long polling**) | 500 ms |
| `max.poll.records` | Max records one `poll()` returns | 500 |
| `max.partition.fetch.bytes` | Max data per partition per fetch | 1 MB |

Raise `fetch.min.bytes` for throughput (same latency-vs-throughput trade-off as `linger.ms`).

**Staying alive, two checks:**

1. **Heartbeats** (is the process alive?): a background thread in the **consumer** sends "I'm alive" to the **group coordinator**. None within **`session.timeout.ms`** (45 s) → considered dead.
2. **Poll deadline** (is it making progress?): `poll()` must be called again within **`max.poll.interval.ms`** (5 min). Otherwise it's considered stuck.

Either way, the **consumer is removed from the group** and its **partitions are reassigned** to others: a **rebalance** (4.4).

**Common real problem:** slow processing → `max.poll.interval.ms` exceeded → kicked out → partitions move → messages **processed again**. Fixes: lower `max.poll.records`, raise `max.poll.interval.ms`, or speed up processing.

**Important facts:**

1. **Ordering per partition only** (offset order within a partition).
2. Consumers only read up to the **high watermark** (copied by all in-sync replicas).
3. **Not thread-safe**: one consumer per thread. For parallelism, add consumers to the group (up to the partition count).
4. **Always `close()`** so partitions are reassigned immediately, not after the 45 s session timeout.
5. **`subscribe(topics)`** = group management, automatic assignment (normal). **`assign(partitions)`** = manual partitions, no group (rare).

### Points to tell the interviewer

- Consumer = **client library**, reads using a **pull model** by calling **`poll()`** in a loop
- Why pull: **own pace**, **batching**, **replay**
- Startup: **`bootstrap.servers`** → join group with **`group.id`** → **group coordinator** assigns partitions, **each partition to only one consumer in the group**
- Resumes from the group's **last committed offset** in **`__consumer_offsets`**, or **`auto.offset.reset`**
- Poll loop: **fetch from partition leaders → deserialize → process → commit**
- **Long polling**: broker holds the fetch until data or `fetch.max.wait.ms`
- Consumer sends **heartbeats** within **`session.timeout.ms`** and must **`poll()` within `max.poll.interval.ms`**, otherwise it's **removed** and its partitions are **rebalanced**

### Interview answer

> "A consumer is a client library in our application that reads from Kafka using a pull model. It calls `poll()` in a loop, so it controls its own pace and can replay from any offset.
>
> On startup, it connects through `bootstrap.servers`, then joins a consumer group using its `group.id`. The group coordinator assigns it partitions, and each partition is assigned to only one consumer in the group.
>
> For each partition, it resumes from the group's last committed offset, which is stored in the `__consumer_offsets` topic. If there isn't one, it uses `auto.offset.reset`.
>
> Then it runs the poll loop: `poll()` sends fetch requests to the leader of each assigned partition and gets back a batch of records. The consumer deserializes them, the application processes them, and then commits the offsets. If no data is available, the broker holds the fetch for a short time, which is long polling.
>
> To stay in the group, the consumer sends heartbeats to the group coordinator within `session.timeout.ms`, and it must call `poll()` again within `max.poll.interval.ms`. Otherwise it's removed from the group, and its partitions are rebalanced to the other consumers."

### Mistakes I made

- Said "**pooling**." It's **polling** / **`poll()`**. **Pull** is the model, **poll** is the method.
- Said "for each partition, one consumer will get assigned." Say "**each partition is assigned to only one consumer in the group**" (a consumer can have several).
- Said "**Kafka** always sends a heartbeat." The **consumer** sends heartbeats **to the group coordinator**.
- Said "must call the pooling maximum interval." Say "must call **`poll()` within `max.poll.interval.ms`**."
- Said "it **removes its partition** and rebalances the other consumer." The **consumer is removed** and its **partitions are reassigned** to the others.
- Forgot **`auto.offset.reset`** for when there's no committed offset.
- Second try ended with "do the remaining operation in our service" and dropped **commit, heartbeats, `max.poll.interval.ms`**. Don't cut the ending, because that's where failure handling is.
- Forgot **why pull** (own pace, replay) and **long polling**.

### Likely interview questions

- **Does Kafka push messages to consumers or do consumers pull?** → Consumers pull.
- **Why does Kafka use a pull model?** → Consumers control their speed, can batch, and can replay from any offset.
- **What if there are no new messages when a consumer polls?** → Long polling: the broker waits up to `fetch.max.wait.ms` before replying empty.
- **Where does a consumer start reading when it joins a group?** → From the group's last committed offset, or `auto.offset.reset` if none.
- **`session.timeout.ms` vs. `max.poll.interval.ms`?** → Heartbeats show the process is alive. `max.poll.interval.ms` shows it's still making progress between polls.
- **A consumer keeps getting kicked out and messages are reprocessed. Why?** → Processing exceeds `max.poll.interval.ms`. Lower `max.poll.records`, raise the interval, or speed up processing.
- **Is `KafkaConsumer` thread-safe?** → No. One consumer per thread.
- **`subscribe()` vs. `assign()`?** → `subscribe` uses group management and automatic assignment. `assign` picks partitions manually, with no group.

---

## 4.2 Consumer groups and partition assignment

### Explanation

A **consumer group** = consumers with the **same `group.id`** that **share the work** of reading a topic. Usually **one group per service**: 3 instances of `billing-service` all use `group.id = billing-service`.

Analogy: a team of cashiers. Each counter (partition) is handled by one cashier at a time, and a cashier can cover several counters if the team is short.

**Three rules:**

1. **Inside a group, each partition goes to exactly one consumer.** No two consumers in a group read the same partition, which keeps per-partition ordering and prevents double processing.
2. **A consumer can have several partitions.**
3. **Different groups are independent**: each gets **every message** and has **its own offsets**.

```
                        ┌──> Group "billing-service":   A, B (share 4 partitions)
Topic "orders" ─────────┤
                        └──> Group "analytics-service": C    (reads all 4 alone)
```

Same group → shared work → **queue**. Different groups → everyone gets everything → **pub/sub**.

**Partition count is the limit** (3-partition topic):

| Consumers | Assignment | Result |
|---|---|---|
| 1 | C1 → P0, P1, P2 | One does all the work |
| 2 | C1 → P0, P1 · C2 → P2 | Uneven but working |
| 3 | one each | Perfect |
| 4 | one each, **C4 → nothing** | C4 idle |

**Max useful consumers in a group = number of partitions.** Extras are idle **standbys** (they take over if one dies, but add no speed). Need more? Add partitions (key-mapping warning applies) or process faster.

**Who decides the assignment:**

- **Group coordinator** (a broker): tracks members, heartbeats, joins and leaves.
- **Group leader** (classic protocol): the first consumer to join computes the assignment with the chosen strategy, and the coordinator distributes it. Done on the client so the strategy can change without touching brokers.
- **Kafka 4.0+ new protocol** (`group.protocol=consumer`): the **broker** computes the assignment, gradually, with no group leader. Faster, smoother rebalances.

**Assignment strategies** (`partition.assignment.strategy`). Example: 2 topics × 3 partitions, consumers A and B.

- **Range:** per topic, continuous ranges. A gets orders-0,1 and payments-0,1 (4), B gets orders-2 and payments-2 (2) → **uneven across topics**. Useful for **co-partitioning** (same partition numbers of related topics on one consumer).
- **Round-robin:** deal all partitions like cards → A 3, B 3. Balanced, but **reshuffles everything** on change.
- **Sticky:** balanced **and** keeps partitions where they are on change (e.g. C joins → only 2 partitions move).
- **Cooperative sticky:** sticky, plus the rebalance happens **step by step**. Only moving partitions pause, and nobody else stops. **Recommended.**

| Strategy | Balance | Moves on change | Stops everyone? |
|---|---|---|---|
| Range | Can be uneven | Many | Yes |
| Round-robin | Even | Many | Yes |
| Sticky | Even | Few | Yes |
| **Cooperative sticky** | Even | Few | **No** |

Java client default: `[RangeAssignor, CooperativeStickyAssignor]`. Many teams set `CooperativeStickyAssignor` explicitly.

**Group ID mistake:** two **different services** sharing a `group.id` (e.g. copied `my-consumer-group`) → Kafka splits partitions between them → each **silently gets only part of the data**. Give each service its own group ID.

**See assignments and lag:**

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group billing-service
```

Shows CURRENT-OFFSET (committed), LOG-END-OFFSET, LAG and CONSUMER-ID per partition.

### Points to tell the interviewer

- Consumer group = consumers with the same **`group.id`** sharing a topic, usually **one per service**
- **Each partition → exactly one consumer in the group**. A consumer can own several.
- **Max useful consumers = number of partitions**. Extras are idle standbys.
- **Different groups are independent**: each gets every message, with its own offsets (queue + pub/sub)
- **Group coordinator** (broker) tracks membership. **Group leader** (a consumer) computes the assignment in the classic protocol. The broker does it in Kafka 4.0's new protocol.
- Strategies: **range, round-robin, sticky, cooperative sticky**. **Cooperative sticky** recommended (balanced, few moves, incremental).
- Don't share a `group.id` across different services

### Interview answer

> "A consumer group is a set of consumers sharing the same `group.id` that work together to read a topic. Usually it's one group per application. Within a group, each partition is assigned to exactly one consumer, though a consumer can own several partitions. That keeps per-partition ordering and avoids double processing. So the maximum useful number of consumers in a group equals the number of partitions, and any extra consumers sit idle as standbys. Different groups are independent: each gets every message and tracks its own offsets, which is how Kafka supports both queue-style and pub/sub-style consumption. The group coordinator, a broker, tracks membership, and in the classic protocol one consumer acts as group leader and computes the assignment using `partition.assignment.strategy`. The options are range, round-robin, sticky and cooperative sticky. Cooperative sticky is generally recommended because it keeps assignments balanced, moves as few partitions as possible, and rebalances incrementally instead of stopping all consumers."

### Likely interview questions

- **What is a consumer group?** → Consumers with the same `group.id` sharing a topic's partitions, each partition going to one consumer.
- **Can two consumers in the same group read the same partition?** → No, only one at a time.
- **More consumers than partitions?** → The extras are idle (standby).
- **How do two different services both get every message?** → Different `group.id`s. Each group gets everything with its own offsets.
- **Who decides which consumer gets which partition?** → The coordinator manages membership. The group leader computes the assignment (classic), or the broker does (Kafka 4.0 protocol).
- **What assignment strategies are there?** → Range, round-robin, sticky, cooperative sticky.
- **Range vs. round-robin?** → Range: contiguous per topic, can be uneven across topics. Round-robin: deals all partitions out evenly.
- **Why is cooperative sticky recommended?** → Balanced, minimal movement, incremental rebalancing without stopping all consumers.
- **Two services accidentally share a `group.id`. What happens?** → They split the partitions, so each silently gets only part of the data.

---

## 4.3 Committing offsets

### Explanation

**Recap:** the committed offset is the group's position per partition, stored in **`__consumer_offsets`**. It's the **next message to read** (processed 41 → commit 42). After a restart or rebalance, the consumer continues from it.

**The order of processing and committing decides what a crash does:**

- **Process → commit:** crash before the commit → restart re-reads the batch → **duplicates, no loss** = **at-least-once**. **Most common.**
- **Commit → process:** crash mid-processing → restart skips past unprocessed records → **loss, no duplicates** = **at-most-once**.

Bookmark analogy: move it **after** reading a chapter (you might re-read a bit) vs. **before** (you might skip pages you never read).

#### Auto commit (default)

```properties
enable.auto.commit=true
auto.commit.interval.ms=5000
```

- **No background timer.** The commit happens **inside `poll()`**: if 5 s have passed since the last commit, it commits the position after the records from **previous** polls, **then** fetches new ones.
- Also commits on **`close()`**.
- **Synchronous loop** → safe, since you've processed those records before calling `poll()` again. A crash re-processes up to ~5 s of messages (at-least-once).
- **Processing in another thread / async** → `poll()` assumes "handed to you" = "processed" and can commit **before** records are done → crash = **lost messages**.

#### Manual commit

```properties
enable.auto.commit=false
```

Your code commits, normally **right after processing**.

```java
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
    for (ConsumerRecord<String, String> r : records) process(r);
    consumer.commitSync();
}
```

- **`commitSync()`**: blocks until confirmed, **retries** temporary errors. Safe, a bit slower.
- **`commitAsync()`**: doesn't block, **no retry**. A late retry of an older offset (e.g. 2000) could overwrite a newer commit (3000) and move the position **backwards**, so it relies on the next commit instead.

**Common pattern: async in the loop, sync on shutdown.**

```java
try {
    while (running) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<String, String> r : records) process(r);
        consumer.commitAsync();
    }
} finally {
    try { consumer.commitSync(); } finally { consumer.close(); }
}
```

**Committing specific offsets:** always **offset + 1** (the next to read). Forgetting the +1 re-processes the last message after every restart.

```java
Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
toCommit.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
consumer.commitSync(toCommit);
```

**How often:**

| Commit after… | Duplicates after crash | Speed |
|---|---|---|
| Every message | At most 1 | Slow |
| Every batch (most common) | Up to one batch | Good |
| Every N messages / few seconds | Up to N / a few seconds' worth | Fastest |

**During a rebalance:** commit processed offsets in **`onPartitionsRevoked`** of a `ConsumerRebalanceListener`, so the new owner doesn't re-process (see 4.4).

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        consumer.commitSync(currentOffsets);
    }
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) { }
});
```

**Advanced, exactly-once into a database:** store the **offset in the same DB transaction** as the results, and on start-up read it from the DB and **`seek()`** there. Results and position can never disagree.

### Points to tell the interviewer

- Committing saves the group's **next offset to read** per partition in **`__consumer_offsets`**
- **Process → commit = at-least-once** (most common). **Commit → process = at-most-once**
- **Auto commit** (default): every **5 s**, **inside `poll()`**, for the **previous** poll's records. Fine for a sync loop, **can lose messages with async processing**
- **Manual commit** (`enable.auto.commit=false`): commit **after processing**
- **`commitSync`** blocks and retries. **`commitAsync`** is fast, **no retry** (could move the offset backwards)
- Pattern: **async in the loop, sync on shutdown**
- Bonus: commit **offset + 1**, commit in **`onPartitionsRevoked`**, offsets in the **same DB transaction** for exactly-once

### Interview answer

> "A committed offset is the consumer group's position in a partition: the next offset to read. It's stored in the `__consumer_offsets` topic, per group and partition, so after a restart or a rebalance, whichever consumer gets that partition continues from there.
>
> The key decision is the order. If the consumer processes first and then commits, a crash in the middle means some records are processed again: duplicates, but no data loss. That's at-least-once. If it commits first and then processes, a crash after the commit skips those records, so data can be lost. That's at-most-once.
>
> There are two ways to commit. Auto commit is the default: `enable.auto.commit=true`, and every `auto.commit.interval.ms`, five seconds by default, the consumer commits inside `poll()` for the records returned by the previous poll. In a simple synchronous loop that's at-least-once, but if records are processed asynchronously, it can commit before they're processed and lose messages.
>
> With manual commit, we set `enable.auto.commit=false` and commit ourselves after processing, which gives full control. We use it for important data, along with idempotent processing to handle duplicates. `commitSync` blocks until the broker confirms and retries on errors, so it's reliable. `commitAsync` is faster but doesn't retry, because a late retry could move the offset backwards. The common pattern is `commitAsync` in the loop and `commitSync` on shutdown."

Bonus lines: "When committing specific offsets, we commit the last processed offset plus one, and during a rebalance we commit in `onPartitionsRevoked`."

### Mistakes I made

- **Got the auto-commit timing backwards.** Said it's "**not** committed inside poll for the previous batch" and "commits **before** 5 seconds." Correct: it **is** committed **inside `poll()`**, for the **previous** poll's records, at the **first `poll()` after 5 s have passed** (polls before that don't commit).
- Forgot the **auto-commit risk**: with **asynchronous** processing it can commit before records are processed → **message loss**.
- Said the committed offset is "the position the consumer has consumed till." Precisely: the **next offset to read** (processed 41 → commit 42), stored **per group, per partition**.
- Said "if a new consumer is joining the partition." Better: "after a **restart or rebalance**, whichever consumer in the group gets the partition continues from there."
- Said "at least **one** / at most **one**." It's **at-least-once / at-most-once**.
- For commit-first, said data is lost "if it crashes before processing." Be specific: the crash comes **after the commit**, before or during processing.
- Said "**enable** auto commit interval ms." The interval is **`auto.commit.interval.ms`** (5 s). The switch is **`enable.auto.commit`**.
- Said "**every** enterprise application uses manual commit." Say "for **important data** or **async processing**."
- Said manual commit makes things **idempotent**. Separate concepts: manual commit controls **when** the offset is saved, idempotency is about **processing code** handling duplicates.
- Said `commitSync` means "data will not lose." Data loss depends on committing **after processing**, not sync vs. async. `commitSync` **blocks until the broker confirms** and **retries**.
- Said `commitAsync` is "fast, **no data**." Meant "**no retry**," because a late retry could **move the offset backwards**.
- Bonus points to add: commit **offset + 1**, and commit in **`onPartitionsRevoked`**.

### My questions

**What does "auto commit happens inside the next `poll()`, for the previous poll's records" mean?**

There's **no background timer**. At each `poll()`, the consumer checks "have 5 s passed since the last commit?" If yes, it commits the position after the records it **already handed out** (previous polls), **then** fetches new records.

Driver analogy: the driver updates the warehouse logbook only **when coming back for the next load**, and only if 5 minutes have passed. What they write = parcels from the **previous** load, already delivered.

Example (each poll returns 10 records, processing takes 2 s, last commit at 0 s = offset 100):

| Time | Code | Inside `poll()` | Committed |
|---|---|---|---|
| 0 s | poll → 100–109 | just committed | 100 |
| 2 s | poll → 110–119 | 2 s, too soon | 100 |
| 4 s | poll → 120–129 | 4 s, too soon | 100 |
| 6 s | poll | 6 s ≥ 5 s → **commit 130**, then fetch 130–139 | **130** |

The 6 s commit doesn't include 130–139 (just fetched, not processed). In a sync loop that's safe. A crash at 5 s → restart from 100 → 100–129 re-processed (**duplicates, no loss**).

With **async hand-off** (`workerThread.submit(records)` then `poll()` again), `poll()` can commit, say, 600 while the worker has only finished 300 → crash → **300–599 lost**. So use **manual commit** when processing happens elsewhere.

> "Auto commit isn't a separate background timer. It happens inside `poll()`. On each call, if `auto.commit.interval.ms` has passed since the last commit, the consumer commits the offsets of the records it returned in previous polls, then fetches new records. In a synchronous loop that's safe, and the worst case after a crash is reprocessing a few seconds of messages. But if records are handed to another thread, `poll()` can commit offsets for records that haven't been processed yet, so a crash can lose them. Then we disable auto commit and commit manually after processing."

**What's the difference between auto and manual commit?**

| | Auto commit | Manual commit |
|---|---|---|
| Setting | `enable.auto.commit=true` (default) | `enable.auto.commit=false` |
| Who commits | The library | Your code |
| When | Inside `poll()`, every 5 s | Where you call `commitSync()`/`commitAsync()`, usually after processing |
| What | Previous polls' records | Whatever you choose, incl. specific offsets |
| Knows records were processed? | **No**, assumes handed out = processed | **Yes** |
| Code effort | None | A bit more |
| Control | Low | Full |
| Duplicates after crash | Up to ~5 s | Up to one batch (or less) |
| Can lose messages? | **Yes**, with async processing | **No**, if committed after processing |
| Guarantee | At-least-once only in a sync loop | Reliable at-least-once |
| Good for | Simple apps, logs, metrics | Orders, payments, async processing |

**One line:** auto commit commits on a timer and assumes you've processed what it gave you. Manual commit lets you commit only once you know processing is done.

Same crash (got 100–109, processed 100–104, crashed): **auto** → result depends on timing (maybe loss, maybe duplicates). **Manual (after processing)** → always restart at 100, duplicates only. That **predictability** is why important systems use manual commit.

> "With auto commit, the default, the consumer commits every five seconds inside `poll()` for the records returned by previous polls. It's simple, but it doesn't know whether those records were processed: in a synchronous loop the worst case is a few seconds of duplicates, but with asynchronous processing it can commit too early and lose messages. With manual commit, we set `enable.auto.commit=false` and call `commitSync` or `commitAsync` right after processing, which gives full control and a reliable at-least-once guarantee for a bit more code. For anything important or asynchronous, manual commit is the safer choice."

**In a Spring Kafka consumer I never call `commitSync()` or `commitAsync()`, but it's still manual commit. How?**

**Spring calls `commitSync()` for you**, right after your listener method finishes. Your code decides *whether* a message is done (return normally or throw), and Spring does the commit.

Three layers make this work:

1. **Auto commit off:** the consumer config sets `enable.auto.commit=false` (a shared config library can hard-code this, in which case an `enableAutoCommit` property is simply ignored).
2. **The container factory's ack mode decides when to commit.** With `AckMode.RECORD`, Spring commits **offset + 1** for each record **after the listener returns normally**, synchronously by default.
3. **Your method only processes.** Spring's **listener container runs the poll loop**:

```
while (running) {
    records = consumer.poll(...)
    for each record:
        listener(record)                      ← your @KafkaListener method
        if it returned normally:
            consumer.commitSync(offset + 1)   ← AckMode.RECORD
}
```

That's **process → commit = at-least-once**.

**How the method ends decides the offset:**

| Listener outcome | Offset |
|---|---|
| Processed successfully, returns | Committed |
| Deliberately skipped (empty message, invalid JSON, "already done," a permanent refusal) → logs and `return` | Committed (skipped on purpose, not retried) |
| Temporary failure (database/downstream service down) → `throw` | Handed to the retry mechanism |

So **`return` = "finished with this message, commit it"**, even when it wasn't processed. Permanent errors should return (retrying can never succeed and only fills the DLT). Temporary errors should throw.

**`@RetryableTopic`** (e.g. `attempts = 4`, backoff 2 s × 2): when the listener throws, Spring publishes the message to a **retry topic** (`<topic>-retry-0`, …), **commits the original offset** (so the main partition isn't blocked), retries after 2 s, 4 s, 8 s, then sends it to the **dead letter topic** (`<topic>-dlt`). That's the poison-pill pattern (retry → DLT → move on) done by Spring.

**Plain Kafka vs. Spring Kafka:**

| Plain Kafka client | Spring Kafka |
|---|---|
| You write the `poll()` loop | The listener container runs it |
| `enable.auto.commit=true` | Usually `false` |
| You call `commitSync()` after processing | `AckMode.RECORD` / `BATCH`: Spring commits after the method returns |
| You commit exactly when you decide | `AckMode.MANUAL` / `MANUAL_IMMEDIATE`: take an `Acknowledgment` parameter and call `ack.acknowledge()` |
| You write retry/DLQ logic | `@RetryableTopic` or error handlers |

**Spring ack modes:**

| Ack mode | Offset committed |
|---|---|
| `RECORD` | After each record's listener returns |
| `BATCH` (Spring's default) | After all records from one `poll()` are processed |
| `TIME` / `COUNT` | After a time interval / number of records |
| `MANUAL` | When you call `ack.acknowledge()`, committed with the next batch |
| `MANUAL_IMMEDIATE` | When you call `ack.acknowledge()`, committed right away |

**Watch out:** with `MANUAL` / `MANUAL_IMMEDIATE`, the listener **must** take an `Acknowledgment` and call `ack.acknowledge()`, or nothing is ever committed.

**Side lesson:** two identical `@KafkaListener` beans on the same topic with the same group ID start **two consumers in one group**, so they **split the partitions**. It works if the code is identical, but editing only one makes half the messages behave differently.

> "We use Spring Kafka, so we don't call `commitSync` ourselves. Auto commit is disabled, and the listener container uses `AckMode.RECORD`, so Spring commits each record's offset synchronously after the listener returns successfully. That gives at-least-once processing. For messages we deliberately don't retry, like invalid JSON or a permanent refusal, we log and return, so the offset is still committed. For transient failures we throw, and `@RetryableTopic` sends the message to retry topics with exponential backoff and finally to a dead letter topic, so one bad message never blocks the partition. If we needed to control the commit point inside the method, we'd use `MANUAL_IMMEDIATE` and call `acknowledgment.acknowledge()`."

### Likely interview questions

- **What does committing an offset mean, and where is it stored?** → Saving the group's next offset to read, per partition, in `__consumer_offsets`.
- **Commit before or after processing?** → After, for at-least-once. Before gives at-most-once.
- **How does auto commit work?** → `enable.auto.commit=true`, every 5 s, inside `poll()`, for the previous poll's records.
- **When can auto commit lose messages?** → When records are processed asynchronously and `poll()` commits before processing finishes.
- **Auto vs. manual commit?** → Auto: on a timer, assumes processed, can lose with async. Manual: after processing, full control, reliable at-least-once.
- **`commitSync` vs. `commitAsync`?** → Sync blocks and retries. Async doesn't block or retry.
- **Why doesn't `commitAsync` retry?** → A late retry of an older offset could overwrite a newer commit and move the position backwards.
- **What offset do you commit after processing offset 41?** → 42.
- **How do you avoid reprocessing when partitions are reassigned?** → Commit in `onPartitionsRevoked` of a `ConsumerRebalanceListener`.
- **Exactly-once processing into a database?** → Store results and offsets in the same DB transaction and `seek()` on start-up, or make processing idempotent.
- **How does Spring Kafka commit offsets if you never call `commitSync()`?** → Auto commit is off, and the listener container commits for you based on the ack mode. With `AckMode.RECORD`, it commits each record's offset + 1 synchronously after the listener returns normally.
- **`AckMode.RECORD` vs. `MANUAL_IMMEDIATE`?** → `RECORD`: Spring commits after the listener returns. `MANUAL_IMMEDIATE`: you take an `Acknowledgment` and call `ack.acknowledge()`, and it commits right away.
- **In a Spring listener, what happens to the offset if you `return` vs. `throw`?** → Return: committed (even if you skipped the message). Throw: handed to the error handler / `@RetryableTopic` (retry topics, then DLT), and the original offset is committed after forwarding.

---

## 4.4 Rebalancing

### Explanation

A **rebalance** = Kafka **reshuffles which consumer reads which partition** in a group. Like counters being handed over when a cashier leaves or joins.

```
Before (2 consumers):   A → P0, P1    B → P2, P3
After C joins:          A → P0        B → P2       C → P1, P3
```

Necessary (dead consumers' partitions must be read), but disruptive.

**Triggers:**

| Trigger | Example |
|---|---|
| Consumer joins | Scale from 2 to 3 pods |
| Consumer leaves cleanly | Pod calls `close()` |
| Consumer crashes | No heartbeats for `session.timeout.ms` (45 s) |
| Consumer stuck | No `poll()` within `max.poll.interval.ms` (5 min) |
| Partitions added | Topic goes from 6 to 12 partitions |
| Subscription changes | Pattern `orders-.*` matches a new topic |

**Eager (classic) rebalancing, "stop the world":** every consumer gives up **all** partitions and stops → all re-join → leader computes a new assignment → everyone resumes. Like closing every counter whenever one cashier leaves.

Problems:

1. **Whole group pauses** (seconds to minutes), lag builds.
2. **Duplicates**: processed-but-uncommitted records are read again by the new owner.
3. **Lost local state/caches.**
4. **Rebalance storms**: a rolling restart of 10 pods can cause ~20 rebalances.

**Cooperative (incremental) rebalancing** (cooperative sticky assignor): only partitions that **actually move** are paused, and everyone else **keeps reading**. Two short rounds: release only the moving partitions, then hand them to the new owner. **Kafka 4.0's new protocol** (`group.protocol=consumer`) lets the broker manage assignment gradually, even smoother.

**Static membership:** `group.instance.id=billing-service-pod-1`. A restart within `session.timeout.ms` → **no rebalance**, same partitions back. Great for Kubernetes rolling restarts. Trade-off: if the pod is really dead, its partitions stay unread until the session timeout.

**Rebalance listener (`ConsumerRebalanceListener`):**

| Method | When | Do |
|---|---|---|
| `onPartitionsRevoked` | Just before partitions are taken | **Commit** offsets, flush, save state |
| `onPartitionsAssigned` | Right after new partitions are given | Load state, `seek()` if offsets are stored elsewhere |
| `onPartitionsLost` | Taken without a handover (e.g. kicked out) | **Don't commit** (someone else may own them), just clean up |

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        consumer.commitSync(currentOffsets);
    }
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) { }
});
```

**Avoiding unnecessary rebalances:**

1. Keep processing under **`max.poll.interval.ms`** (lower `max.poll.records`, faster processing, or raise the interval). The most common cause.
2. **`heartbeat.interval.ms` (3 s) ≤ ⅓ of `session.timeout.ms` (45 s)**, so a blip or GC pause doesn't kick out a healthy consumer.
3. Use the **cooperative sticky** assignor.
4. Use **static membership** for frequently restarted apps.
5. Always **`close()`** on shutdown.
6. Make processing **idempotent** (some re-processing always happens).

**Noticing rebalances:** logs ("Revoke previously assigned partitions," "(Re-)joining group"), `kafka-consumer-groups.sh --describe` state (`PreparingRebalance`, `Stable`), rebalance metrics, lag rising across the whole group.

### Points to tell the interviewer

- A rebalance **reassigns partitions** among the consumers in a group
- Triggers: consumer **joins, leaves, crashes** (`session.timeout.ms`), **stuck** (`max.poll.interval.ms`), **partitions added**, subscription changes
- **Eager:** everyone gives up **all** partitions → **whole group pauses**, lag, **reprocessing**, **rebalance storms** on deploys
- **Cooperative sticky:** only **moving** partitions pause, the rest keep consuming
- **Static membership** (`group.instance.id`): restart within `session.timeout.ms` → **no rebalance**, same partitions
- Commit offsets in **`onPartitionsRevoked`**
- Bonus: avoid rebalances (processing under `max.poll.interval.ms`, heartbeat ≤ ⅓ session timeout, `close()`, idempotent processing). `onPartitionsLost` → don't commit. Kafka 4.0 broker-side protocol.

### Interview answer

> "A rebalance is when Kafka reshuffles which consumer reads which partition in a group. It's triggered when a consumer joins, leaves, or crashes and stops heartbeating within `session.timeout.ms`, or gets stuck and doesn't call `poll()` within `max.poll.interval.ms`. It also happens when partitions are added to a subscribed topic.
>
> With the eager protocol, every consumer gives up all its partitions, all consumers re-join the group, get a new assignment, and then resume. During that time the whole group stops consuming, so lag increases, and uncommitted records get processed again. Rolling deploys can even cause rebalance storms.
>
> The cooperative sticky assignor solves most of this: only the partitions that need to move are revoked. For example, if A and B have three partitions each and C joins, A gives up one and B gives up one, and those go to C, while A and B keep processing the rest. So the group never fully stops.
>
> Static membership, using `group.instance.id`, goes further: a consumer that restarts within the session timeout gets its partitions back with no rebalance at all. In code, we commit offsets in `onPartitionsRevoked`.
>
> To avoid unnecessary rebalances, we keep processing time under `max.poll.interval.ms`, tune heartbeats, close consumers cleanly, and make processing idempotent."

### Mistakes I made

- Said every consumer "gives up and **design** all its partitions." Say "gives up (**revokes**) all its partitions."
- Said "then it will get **restarted**." Consumers don't restart: they **re-join**, get a **new assignment**, and **resume**.
- Described the eager problem only as duplicates and lag. Lead with: **the whole group stops consuming**. Bonus: **rebalance storms** in rolling deploys.
- Said cooperative sticky applies "**only when a new consumer joins**." It applies to **any** change. The point is **only partitions that need to move are revoked**, and others keep reading.
- Tangled example ("only P3 and B from P3"). Say: "A and B have 3 each, C joins, **A gives up one and B gives up one**, those go to C, and A and B keep processing the rest."
- Said "keep processing under time, max poll interval." Say "keep **processing time under `max.poll.interval.ms`** (e.g. smaller `max.poll.records`)."
- Said "close consumer **clearly**." It's "close the consumer **cleanly**" (`close()` leaves the group immediately).
- Said "or added to subscribe the topic." Say "partitions **added to a subscribed topic**, or the **subscription changes**."
- **Forgot static membership** (`group.instance.id`: restart within `session.timeout.ms` → no rebalance). It's a must-say point.
- **Forgot the rebalance listener**: commit offsets in **`onPartitionsRevoked`**.

### Likely interview questions

- **What is a consumer group rebalance?** → Redistributing partitions among the consumers in a group.
- **What triggers a rebalance?** → Join, leave, crash (session timeout), stuck (`max.poll.interval.ms`), partitions added, subscription change.
- **Why are rebalances bad?** → With eager rebalancing the whole group stops, lag grows, uncommitted records are reprocessed, local state is lost.
- **Eager vs. cooperative rebalancing?** → Eager: all consumers give up all partitions. Cooperative: only moving partitions are revoked, others keep consuming.
- **What is static membership?** → A fixed `group.instance.id`, so a restart within `session.timeout.ms` gets the same partitions back without a rebalance.
- **How do you avoid duplicate processing during a rebalance?** → Commit in `onPartitionsRevoked` and make processing idempotent.
- **Consumers rebalance every few minutes. How do you investigate?** → Check processing time vs. `max.poll.interval.ms`, heartbeat/session settings, GC pauses, restarts. Fix with smaller `max.poll.records`, cooperative assignor, static membership.
- **What's `onPartitionsLost`?** → Partitions taken without a handover, so you must not commit for them.
- **Why `heartbeat.interval.ms` ≤ ⅓ of `session.timeout.ms`?** → So one or two missed heartbeats don't remove a healthy consumer.

---

## 4.5 Delivery guarantees on the consumer side

### Explanation

End-to-end guarantees depend on **both halves**:

```
Producer ──write──> Kafka ──read──> Consumer ──process──> DB / API / topic
└──── producer side ────┘          └────────── consumer side ─────────┘
```

A message written exactly once can still be **processed twice or not at all** by the consumer.

| Guarantee | Meaning | Consumer gets it by |
|---|---|---|
| At-most-once | 0 or 1 times, may be lost | **Commit → process** |
| At-least-once | 1+ times, may be duplicated | **Process → commit** |
| Exactly-once | Exactly 1 time | Transactions (Kafka → Kafka), or offsets stored with results |

**At-most-once:** a crash during processing → records skipped forever. Auto commit with async processing can land here by accident. Use for metrics, frequent sensor readings, live dashboards.

**At-least-once (usual):** a crash or rebalance before the commit → reprocessing, never loss. Pair with **idempotent processing**.

**Exactly-once, case A: Kafka → process → Kafka.** "Write output" and "commit input offset" are separate actions, so a crash in between causes duplicates. Fix: **Kafka transactions** commit both atomically.

```
Begin transaction
  write result to "orders-with-tax"
  commit input offset for "orders"   (sendOffsetsToTransaction)
Commit transaction                    ← both or nothing
```

Needs a producer **`transactional.id`**, **`sendOffsetsToTransaction()`**, and downstream consumers with **`isolation.level=read_committed`**. Kafka Streams: `processing.guarantee=exactly_once_v2`. Details in Section 10.

**Exactly-once, case B: Kafka → external system (DB, API, email).** Kafka transactions **can't** include them. Options:

1. **Offset in the same DB transaction** as the result, then `seek()` to it on start-up.
2. **At-least-once + idempotent processing** (more common) = **"effectively once"**: delivered maybe twice, effect applied once.

**`isolation.level`:**

| Value | Sees | Default |
|---|---|---|
| `read_uncommitted` | All messages, including aborted/open transactions | Yes |
| `read_committed` | Only committed transactions + normal messages | No |

Use `read_committed` if producers use transactions.

**Idempotent processing techniques:**

1. **Processed-events table**: unique `eventId`, inserted **in the same DB transaction** as the work. A duplicate fails the unique constraint → rollback → no double charge.

```sql
BEGIN;
  INSERT INTO processed_events (event_id) VALUES ('evt-8f2a');
  UPDATE accounts SET balance = balance - 1499 WHERE id = 42;
COMMIT;
```

2. **Upsert**: `INSERT ... ON CONFLICT (order_id) DO UPDATE SET status = 'PAID'`.
3. **Set, don't add**: `status = 'PAID'` is safe to repeat. `balance = balance - 1499` isn't (unless deduplicated).
4. **Version checks**: `UPDATE products SET price = 999, version = 7 WHERE id = 55 AND version < 7`.
5. **Idempotency keys** for external APIs (e.g. payment providers return the original result on a retry with the same key).

**Poison pill:** one message that always fails blocks its partition (ordering). Retry a few times → send to a **dead letter topic** (e.g. `orders-dlq`) with the error → **commit and move on** → investigate separately (Section 13).

| Goal | Approach | Duplicates? | Loss? |
|---|---|---|---|
| At-most-once | Commit → process | No | Yes |
| At-least-once | Process → commit | Yes | No |
| Effectively once (most common) | Process → commit + idempotent processing | Harmless | No |
| Exactly-once, Kafka → Kafka | Transactions + `read_committed` | No | No |
| Exactly-once, Kafka → DB | Offsets in same DB transaction + `seek()` | No | No |

### Points to tell the interviewer

- Depends on **commit vs. process order**: **commit → process = at-most-once**, **process → commit = at-least-once**
- **Most systems: at-least-once + idempotent processing** ("effectively once")
- Idempotent: **unique event ID in the same DB transaction**, **upserts**, **set instead of add**, **version checks**, **idempotency keys**
- **Exactly-once Kafka → Kafka:** **transactions** (`sendOffsetsToTransaction`) + consumers on **`read_committed`**, or Kafka Streams `exactly_once_v2`
- **Exactly-once to a DB:** Kafka transactions don't cover it, so **offsets in the same DB transaction** + `seek()`, or idempotent writes
- Bonus: end-to-end = producer + consumer sides. `read_uncommitted` is the default. Poison pill → retry → **dead letter topic** → commit and move on

### Interview answer

> "On the consumer side, the delivery guarantee depends on when offsets are committed relative to processing. Committing before processing gives at-most-once: a crash can lose messages but never duplicates them. Processing before committing gives at-least-once: nothing is lost, but a crash or rebalance can cause reprocessing. Most systems use at-least-once and make processing idempotent, for example by storing a unique event ID in a processed-events table in the same database transaction, using upserts, or checking versions. That's often called effectively-once. True exactly-once depends on where results go. For Kafka-to-Kafka processing, we use transactions: the producer writes the output and commits the consumer's offsets atomically with `sendOffsetsToTransaction`, and downstream consumers use `isolation.level=read_committed`, or we use Kafka Streams with `exactly_once_v2`. For an external database, Kafka transactions don't cover it, so we either store the offsets in the same database transaction as the results, or rely on idempotent writes."

### Likely interview questions

- **At-most-once vs. at-least-once on the consumer?** → Commit before processing vs. process before committing.
- **Which guarantee do most systems use, and how do they handle duplicates?** → At-least-once with idempotent processing.
- **How do you make a consumer idempotent?** → Unique event ID in a processed-events table (same DB transaction), upserts, set instead of add, version checks, idempotency keys.
- **How does Kafka achieve exactly-once for read-process-write?** → Transactions: output and input offsets committed atomically (`sendOffsetsToTransaction`), consumers on `read_committed`.
- **What does `isolation.level=read_committed` do?** → Skips messages from aborted or still-open transactions.
- **Can Kafka transactions give exactly-once when writing to a database?** → No. Store offsets in the same DB transaction, or use idempotent writes.
- **What does "effectively once" mean?** → Delivered possibly more than once, but the effect is applied once thanks to idempotent processing.
- **One message keeps failing and blocks the partition. What do you do?** → Retry a few times, send it to a dead letter topic, commit, move on.

# Section 5: Reliability and replication

## 5.1 Leaders, followers and how replication works

### Explanation

Brokers are ordinary machines: disks fail, servers crash, a zone can lose power. If a partition lived on only one broker, losing that broker would **lose the data** and **stop** reads and writes for it. **Replication** keeps **copies of each partition on several brokers**.

The **replication factor (RF)** is set **per topic** and means "how many copies of each partition". RF 3 is the standard. Every partition then has 3 replicas, always on **3 different brokers**:

```
Topic "orders", 3 partitions, RF = 3

            Broker 1        Broker 2        Broker 3
orders-0    LEADER          follower        follower
orders-1    follower        LEADER          follower
orders-2    follower        follower        LEADER
```

- Replication is **per partition**. One replica is the **leader**, the rest are **followers**.
- Every broker leads some partitions and follows others, so the load is **spread out**.
- Two replicas of the same partition are **never** on the same broker.

**Leader:** takes all writes, serves reads by default, tracks how far each follower has got, and decides when a write is safe for `acks=all`.
**Followers:** copy the leader's log in the same order with the same offsets, and stand ready to take over.

#### Followers pull, like consumers

The leader does **not** push. Followers send the **same kind of fetch request a consumer uses**:

```
Follower ──"give me orders-0 FROM offset 1,205"──> Leader
         <──── messages 1,205 … 1,230 ──────────
Follower writes them, then asks again FROM 1,231
```

When a follower asks "from 1,231", the leader learns it **already has everything up to 1,230**. That's how the leader tracks progress, with no separate "ack" message.

#### One write with `acks=all`

1. Producer sends M to the leader. 2. Leader appends it at offset 1,230. 3. Followers fetch M and write it. 4. Their next fetch says "from 1,231". 5. Once all **in-sync** replicas have it, the leader replies **to the producer**: saved.

With `acks=1` the leader replies after step 2, which is why it can lose data.

#### Rack awareness

Set `broker.rack=<rack or zone>` on each broker, and Kafka puts a partition's replicas in **different racks or zones**, so a zone outage leaves copies alive. Consumers can also read from a **follower in their own zone** with `replica.selector.class` (broker) and `client.rack` (consumer).

#### Preferred leader

The **first broker in the replica list** is the **preferred leader**. The **controller** picks leaders, not producers or consumers. After a failed broker comes back (as a follower), `auto.leader.rebalance.enable=true` (default) moves leadership back to it so load is even.

#### Seeing it

```
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
```

**Leader** = current leader, **Replicas** = all copies (first = preferred), **Isr** = copies that are in sync. If Isr is shorter than Replicas, the partition is **under-replicated**.

#### Replication is not a backup

Deleting a topic, writing bad data, and retention all apply to **every** replica. Replication protects against **hardware failure**, not **mistakes**.

#### The cost

RF 3 = **3× disk** plus extra network traffic. That's why 3 (not 5 or 7) is the usual balance.

### Points to tell the interviewer

- Replication = **copies of each partition** on **different brokers**, so a broker failure loses **no data** and causes **no downtime**
- **Replication factor** is **per topic**, usually **3**
- **One leader** per partition (all writes, reads by default). **Followers** copy the log, same order and offsets, and can take over
- Leadership is **spread across brokers**. Replicas of one partition are **never on the same broker**
- **Followers pull** with fetch requests, like consumers. The **fetch offset** tells the leader how far they've copied
- `acks=all`: leader replies **to the producer** only after **all in-sync replicas** have the message
- **Rack awareness** (`broker.rack`) spreads replicas across zones. `client.rack` lets consumers read from a nearby follower
- **Preferred leader** = first in the replica list, chosen by the controller. Leadership moves back after recovery
- **Not a backup**: deletes, bad data and retention hit every replica

### Interview answer

> "Kafka replicates each partition across multiple brokers, so if a broker fails we don't lose data and the partition stays available. How many copies we keep is the replication factor, which is set per topic, and three is the standard. Out of those three replicas, one is the leader, which handles all writes and, by default, all reads. The other two are followers on different brokers, and they keep an exact copy of the leader's log, same order and same offsets, so one of them can take over if the leader fails. Leadership is spread out, so each broker is the leader for some partitions and a follower for others.
>
> Followers copy data by pulling, the same way a consumer polls. A follower sends a fetch request saying 'give me data from offset 1,231', the leader sends back everything from there, and the follower writes it to its own log. That fetch offset also tells the leader how far each follower has caught up. So with `acks=all`, the leader waits until all the in-sync replicas have fetched the message, and only then replies to the producer that the write is saved.
>
> One thing I'd point out: replication isn't a backup. If someone deletes a topic, writes bad data, or retention removes old messages, that happens on every replica. Replication protects us against hardware failure, not against mistakes."

### Mistakes I made

- **"Leader will reply to all its followers."** No. The leader replies **to the producer**, and only after all in-sync replicas have the message.
- **"Whoever the first consumer is becomes the leader."** No. Consumers have nothing to do with it. The **controller** picks the leader, normally the **first broker in the replica list** (the preferred leader).
- **"The follower asks for offset 1 to 100."** A follower asks **"from offset X"**, not for a range. The leader sends what it has from there, and that offset tells the leader how far the follower got.
- **"The leader waits for the follower to reply back."** Followers don't send a separate ack. The leader knows they have the message from their **next fetch offset**.
- **"With RF 3 the leader waits for all three."** It waits for all **in-sync** replicas, which can be fewer than RF. `min.insync.replicas` sets the minimum (Part 2).
- **"It does not fail, lose the data."** Say both benefits clearly: **no data loss** *and* **stays available**, because a follower takes over.
- **"Data will be written from all the places" (retention).** Meant **deleted from all replicas**. Say it as: deletes, bad data and retention apply to **every** replica, so it's not a backup.
- "Browsers" → **brokers** (slip of the tongue, but interviewers notice).
- Missed: replicas of one partition are **never on the same broker**, leadership is **spread across brokers**, followers keep the **same order and offsets**. Good-to-add: rack awareness, preferred leader, `--describe` Isr column, 3× disk cost.

### My questions

### Likely interview questions

- **What is the replication factor?** → The number of copies of each partition, set per topic. Usually 3.
- **What's the difference between a leader and a follower?** → The leader handles writes (and reads by default). Followers copy its log and can take over.
- **Does the leader push data to followers?** → No. Followers pull it with fetch requests, like consumers.
- **How does the leader know how far each follower has copied?** → From the offset in each follower's fetch request.
- **Can two replicas of a partition be on the same broker?** → No. Replicas are always on different brokers.
- **What is rack awareness?** → Setting `broker.rack` so replicas are spread across racks or availability zones.
- **Can consumers read from followers?** → Yes, with `replica.selector.class` and `client.rack`. By default they read from the leader.
- **What is a preferred leader?** → The first replica in the list. Kafka moves leadership back to it to keep load balanced.
- **Is replication a backup?** → No. Deletes, bad data and retention apply to every replica.
- **What does an under-replicated partition mean?** → The ISR has fewer replicas than the full replica list, so some copies are behind.

## 5.2 In-sync replicas (ISR) in depth

### Explanation

The **ISR (in-sync replicas)** is the list of replicas of a partition that are **fully caught up** with the leader. The **leader is always in it**.

```
orders-0   Replicas: 1,2,3   Isr: 1,2,3   ← all healthy
orders-0   Replicas: 1,2,3   Isr: 1,3     ← broker 2 has fallen behind
```

Think of a **group trek**: the guide (leader) walks ahead, anyone keeping up is "in sync", and someone who stops too long is marked "behind" until they catch up.

#### When is a follower "in sync"?

It's **time-based**: `replica.lag.time.max.ms=30000` (30 s). A follower stays in the ISR if it has **caught up to the end of the leader's log at least once in the last 30 seconds**.

Old Kafka used a message count (`replica.lag.max.messages`, removed). During a traffic burst every healthy follower was briefly "1,000 behind" and got kicked out. Time asks "are you keeping up?", not "are you behind this second?"

#### Why followers drop out

Broker **crash/restart**, **slow disk** or overload, long **GC pause**, **network** trouble. Once caught up, the follower is **added back automatically**. The **leader** decides shrink/expand and reports it to the **controller**, which stores it in cluster metadata.

#### Why the ISR matters

1. **`acks=all` waits for the ISR only**, not every replica, so one slow broker doesn't freeze writes.
2. **A new leader is chosen from the ISR**, because those replicas have every acknowledged message (choosing outside it = unclean election, 5.4).

#### The danger: ISR shrinks to just the leader

`Replicas: 1,2,3  Isr: 1` → `acks=all` now waits for only the leader, which is **no safer than `acks=1`**.

#### `min.insync.replicas`

"Don't accept an `acks=all` write unless at least this many replicas are in sync." If the ISR is smaller, the producer gets **`NotEnoughReplicasException`** and the write is **rejected**. Kafka prefers stopping over silently risking data.

- Applies only to **`acks=all`**. `acks=1`/`acks=0` writes still succeed.
- **Reads still work.**
- Default is **1** (no protection), so set it in production.

| Brokers down (RF 3, min ISR 2, acks=all) | ISR | Writes | Data loss? |
|---|---|---|---|
| 0 | 3 | Work | No |
| 1 | 2 | Work | No |
| 2 | 1 | Rejected (`NotEnoughReplicas`) | No |

- **Why not 3?** Any single broker restart stops all writes.
- **Why not 1?** `acks=all` silently becomes `acks=1` when the ISR shrinks.
- Rule of thumb: **min.insync.replicas = RF − 1**, always **less than RF**.

#### Monitoring

| Signal | Meaning |
|---|---|
| **UnderReplicatedPartitions** | ISR smaller than replica list. Should be **0** |
| **UnderMinIsrPartitionCount** | ISR below min ISR: `acks=all` writes are **failing** |
| **IsrShrinksPerSec / IsrExpandsPerSec** | Replicas flapping in and out: slow/overloaded broker |

`kafka-topics.sh --describe --under-replicated-partitions` and `--under-min-isr-partitions` show them from the CLI.

### Points to tell the interviewer

#### Must say

- **ISR** = replicas **fully caught up** with the leader. **Leader is always in it**
- In sync = caught up to leader's log end within **`replica.lag.time.max.ms` (30 s)**. **Time-based**, not message count
- Drops out on crash, slow disk, GC pause, network. **Rejoins automatically** when caught up
- **`acks=all` waits for the ISR**, not all replicas, so a slow follower doesn't block writes
- **New leader is chosen from the ISR**, so no acknowledged data is lost
- **Danger:** ISR can shrink to only the leader, making `acks=all` ≈ `acks=1`
- **`min.insync.replicas`**: if ISR is smaller, `acks=all` writes fail with **`NotEnoughReplicasException`**
- Standard: **RF 3 + min ISR 2 + acks=all** → survives 1 broker down; with 2 down writes stop but **no data loss**

#### Good to add

- Time-based because a message count kicked out healthy followers during **traffic bursts**
- **Leader** shrinks/expands the ISR, **controller** records it
- min ISR affects **only `acks=all`** producers. **Reads keep working**. Default is **1**
- **Why not min ISR = RF?** One broker restart blocks writes. Rule: **RF − 1**
- Monitor **UnderReplicatedPartitions** (should be 0) and **UnderMinIsrPartitionCount**

#### One-line scripts

- "The ISR is the set of replicas fully caught up with the leader, and the leader is always in it."
- "`acks=all` doesn't mean all replicas, it means all *in-sync* replicas."
- "`min.insync.replicas` makes Kafka refuse a write rather than store it with too few copies."
- "RF 3, min ISR 2 and `acks=all` tolerates one broker failure with zero impact and zero data loss."

### Interview answer

> "The ISR, or in-sync replicas, is the set of replicas that are fully caught up with the leader, and the leader is always part of it. A follower stays in sync as long as it has caught up to the end of the leader's log within `replica.lag.time.max.ms`, 30 seconds by default. If it falls behind because of a crash, a slow disk or a GC pause, the leader removes it from the ISR and adds it back once it catches up. The ISR matters for two reasons. First, with `acks=all` the leader waits only for the replicas in the ISR, so one slow broker doesn't block writes. Second, when a leader fails, the new leader is chosen from the ISR, so no acknowledged data is lost. The risk is that the ISR can shrink to just the leader, which makes `acks=all` no safer than `acks=1`. That's why we set `min.insync.replicas`: if the ISR is smaller than that, `acks=all` writes are rejected with `NotEnoughReplicasException` instead of being stored with too few copies. The usual production setup is replication factor 3, `min.insync.replicas` 2 and `acks=all`. That tolerates one broker failure without any impact, and if two fail, writes stop rather than risking data loss."

### Mistakes I made

### My questions

#### RF 3, min ISR 2: what if the leader can't get the write onto both followers?

- **One follower falls behind:** ISR = leader + 1 follower = 2. That's ≥ min ISR, so `acks=all` writes **keep working**.
- **Both followers fall behind:** ISR = only the leader = 1. That's < min ISR, so Kafka **rejects** the write with `NotEnoughReplicasException`. Nothing is stored with too few copies, everything already acknowledged is safe, and consumers keep reading.
- **The leader's own disk dies:** the leader goes down, and a **new leader is chosen from the ISR**, which has every acknowledged message.

### Likely interview questions

- **What is the ISR?** → The replicas fully caught up with the leader, including the leader.
- **When is a follower removed from the ISR?** → When it hasn't caught up to the leader's log end within `replica.lag.time.max.ms` (30 s).
- **Why is it time-based and not message-count based?** → Traffic bursts would wrongly kick out healthy followers.
- **Does `acks=all` wait for all replicas?** → No, for all replicas in the ISR.
- **What does `min.insync.replicas` do?** → Rejects `acks=all` writes when the ISR is smaller than this number.
- **RF 3, min ISR 2, two brokers down: what happens?** → `acks=all` writes fail with `NotEnoughReplicasException`. Reads work, no data lost.
- **Why not set `min.insync.replicas` equal to RF?** → A single broker restart would block all writes.
- **Does `min.insync.replicas` affect `acks=1` producers?** → No, only `acks=all`.
- **Why choose the new leader from the ISR?** → ISR replicas have every acknowledged message.
- **What is an under-replicated partition and why monitor it?** → ISR smaller than the replica list. Early warning before data is at risk.

## 5.3 The high watermark: what consumers are allowed to read

### Explanation

**The problem:** the leader has offset 105 but followers haven't copied it yet. A consumer reads 105. The leader crashes, and a follower without 105 becomes leader. The consumer has processed a message the cluster now says **never existed**, and different consumers see **different histories**. The **high watermark** prevents this.

#### Two offsets

- **Log End Offset (LEO):** the **next offset to be written** on a replica. Each replica has its own.
- **High Watermark (HW):** everything below it is on **every ISR replica**. **HW = smallest LEO in the ISR.**

```
                 offsets present     LEO
Leader (B1)      0 … 107             108
Follower (B2)    0 … 105             106
Follower (B3)    0 … 103             104   ← slowest in ISR

High watermark = min(108, 106, 104) = 104  → consumers read 0 … 103
```

Offsets 104–107 exist on the leader but stay **hidden** until the slowest in-sync follower has them.

**Analogy:** a teacher (leader) writes 10 lines on the board, students (followers) have copied only 8. The 8 lines in everyone's notebook are "safe", so consumers may read only those. If the teacher leaves and a student takes over, lines 9–10 aren't in their notebook.

#### How the HW moves

1. Producer writes; leader's LEO grows. 2. Followers fetch; their fetch offsets tell the leader their LEO. 3. Leader sets **HW = min LEO of ISR**. 4. Leader sends the HW to followers **in fetch responses**. 5. Consumers can now read the new messages.

**"Committed message"** here = below the HW. It is **not** the same as committing **consumer offsets**.

#### Link to `acks`

- **`acks=all`:** producer's reply comes when the HW passes its message, so "acknowledged" ≈ "visible".
- **`acks=1`:** producer hears back sooner, but **consumers still wait for the HW**. `acks=1` doesn't make messages reach consumers faster, it just risks losing them.

#### A slow follower holds back the HW

HW follows the **slowest** ISR replica, so a slow follower delays reads and `acks=all` replies, until `replica.lag.time.max.ms` drops it from the ISR.

#### Leader failure: messages above the HW

Leader B1 (0…107, HW 104) crashes, B2 (0…105) becomes leader. Offsets 104–107 were **never acknowledged** with `acks=all` and **never read**. When B1 returns as a follower it **truncates** its log to match the new leader. So **anything read or acknowledged (`acks=all`) survives**. Modern Kafka uses the **leader epoch** (a counter bumped on each leadership change) to pick the truncation point safely; old HW-based truncation could lose data in rare cases.

#### In practice

- **Consumer lag = HW − committed offset** (the consumer's "end of partition" is the HW, not the leader's LEO).
- `read_committed` consumers read only up to the **Last Stable Offset (LSO)**, which is ≤ HW and stops before any open transaction.

### Points to tell the interviewer

#### Must say

- **LEO** = next offset to write on a replica. **HW** = **smallest LEO in the ISR**
- **Consumers read only below the HW**, so they never see a message that could disappear
- Why: a message only on the leader could be lost if the leader fails before followers copy it
- Leader learns follower positions from **fetch requests**, sends the HW back in **fetch responses**
- `acks=all` reply ≈ HW passing the message. `acks=1` replies sooner, but **consumers still wait for the HW**
- On leader failure, messages above the HW may be **truncated**, but nobody **acknowledged** (`acks=all`) or **read** them

#### Good to add

- "Committed message" (below HW) ≠ consumer **offset commit**
- A **slow ISR follower holds back the HW** until it's dropped after `replica.lag.time.max.ms`
- Modern Kafka uses **leader epochs** for safe truncation
- **Lag = HW − committed offset**. `read_committed` consumers stop at the **LSO** (≤ HW)

#### One-line scripts

- "The high watermark is the smallest log end offset in the ISR, and consumers can't read past it."
- "Consumers only see data that's on every in-sync replica, so a leader failure never takes back something they've read."
- "`acks=1` makes the producer's reply faster, not the consumer's view."

### Interview answer

> "Every replica has a log end offset, the next offset it will write. The leader also tracks the high watermark, which is the smallest log end offset across the in-sync replicas, so everything below it is on every in-sync replica. Consumers are only allowed to read up to the high watermark. That matters because if consumers could read a message that existed only on the leader, and the leader crashed before followers copied it, the new leader wouldn't have it, and consumers would have seen a message the cluster then lost. The leader learns each follower's position from their fetch requests, advances the high watermark, and passes it to followers in the fetch responses. With `acks=all`, the producer is acknowledged roughly when the high watermark passes its message. With `acks=1` the producer hears back sooner, but consumers still can't see the message until it's replicated. If a leader fails, messages above the high watermark may be truncated, but none of them were acknowledged with `acks=all` or read by any consumer. Modern Kafka uses leader epochs to decide that truncation point safely."

### Mistakes I made

### My questions

#### Leader has up to 107, B2 up to 105, B3 up to 103. What can consumers read?

- Both followers in the ISR → HW follows the **slowest** (B3) → consumers read **up to 103**.
- If B3 stays behind too long and is dropped from the ISR → HW follows B2 → consumers read **up to 105**.

#### "If the leader dies, won't we lose 104–107?"

Those messages were on the leader only, so yes, they can be truncated. But with **`acks=all`** the producer was **never told they were saved** (the leader acknowledges only once every ISR replica has the message). The producer sees a timeout or error and **retries**, and the new leader takes them. And no consumer read them, because they were above the HW. So **nothing acknowledged is lost**.
With **`acks=1`**, the leader would already have said "saved", so those messages would be **really lost**.

### Likely interview questions

- **What is the high watermark?** → The smallest log end offset in the ISR. Messages below it are on all in-sync replicas.
- **What is the log end offset?** → The next offset to be written on a replica.
- **Why can't consumers read up to the leader's LEO?** → Those messages may not be replicated yet and could disappear if the leader fails.
- **What does "committed message" mean in replication?** → A message below the HW. Not a consumer offset commit.
- **How do followers learn the HW?** → From the leader's fetch responses.
- **Does `acks=1` make messages visible to consumers faster?** → No. Consumers still wait for the HW.
- **What holds back the HW?** → The slowest follower in the ISR, until it's removed after `replica.lag.time.max.ms`.
- **What happens to messages above the HW when the leader fails?** → They may be truncated, but they were never acknowledged (`acks=all`) or read.
- **What is a leader epoch?** → A counter that increases on each leadership change, used to find safe truncation points.
- **How is consumer lag measured?** → HW minus committed offset (LSO for `read_committed`).

## 5.4 Broker failure and leader election

### Explanation

#### The controller notices

The **controller** manages cluster metadata. In KRaft there are a few controller nodes (usually 3); one is **active**. Every broker sends it a **heartbeat**:

```properties
broker.heartbeat.interval.ms=2000     # heartbeat every 2 s
broker.session.timeout.ms=9000        # no heartbeat for 9 s = broker dead
```

Like a guard's **roll call**: no answer for 9 seconds, you're marked absent and your duties are reassigned.

#### A broker dies, step by step

Broker 1 was **leader of orders-0** and **follower of orders-1**.

```
orders-0   Replicas: 1,2,3   Leader: 1   Isr: 1,2,3     ← before
orders-0   Replicas: 1,2,3   Leader: 2   Isr: 2,3       ← after
```

1. Controller notices: no heartbeat for 9 s.
2. For each partition broker 1 led, it picks a **new leader from the ISR** (next live in-sync replica in the list).
3. It **bumps the leader epoch**.
4. It **removes broker 1 from every ISR** (orders-1 just gets a smaller ISR).
5. It **publishes new metadata**.
6. Clients get `NOT_LEADER_OR_FOLLOWER` (or a connection error), **refresh metadata and retry** on the new leader. **Idempotence** stops retries from creating duplicates.

Usually takes **a few seconds**.

#### Clean vs unclean leader election

**Clean** = new leader from the ISR, no acknowledged data lost. If **every ISR replica is dead** and only an out-of-sync one is alive:

| Choice | Setting | Result |
|---|---|---|
| Wait | `unclean.leader.election.enable=false` (**default**) | Partition **offline** until an ISR replica returns. **No data loss** |
| Use out-of-sync replica | `unclean.leader.election.enable=true` | **Available** quickly, missing messages **lost forever** |

Consistency vs availability: keep **false** for payments/orders; maybe **true** for metrics/logs/clicks. With RF 3 + min ISR 2 this situation is rare.

#### The dead broker comes back

Returns as a **follower** → uses the **leader epoch** to find where its log diverges and **truncates** → **fetches** and catches up → **rejoins the ISR** → `auto.leader.rebalance.enable` later gives **preferred leadership** back.

#### Planned restarts: controlled shutdown

On a normal stop (SIGTERM) the broker tells the controller first, the controller **moves leadership away**, then the broker stops. **Almost no unavailability.** Rolling upgrades: **one broker at a time**, wait for under-replicated partitions = 0 before the next.

#### Controller failure

KRaft controllers form a **Raft quorum**. If the active one dies, the others **elect a new one** in seconds. Needs a **majority**: 3 → lose 1, 5 → lose 2 (hence odd numbers). Brokers **keep serving** existing leaders meanwhile; only metadata changes wait.

#### Signals to watch

| Metric | Healthy | If not |
|---|---|---|
| **OfflinePartitionsCount** | 0 | Partitions with **no leader**: no reads/writes |
| **ActiveControllerCount** | Exactly 1 (cluster-wide) | 0 = no controller, >1 = badly wrong |
| **UnderReplicatedPartitions** | 0 | Broker down or slow |
| **UncleanLeaderElectionsPerSec** | 0 | Data may have been lost |

### Points to tell the interviewer

#### Must say

- **Controller** detects failure through missed **heartbeats** (`broker.session.timeout.ms`, 9 s)
- New leader is chosen **from the ISR** by the controller, **leader epoch bumped**, metadata published
- Clients get **`NOT_LEADER_OR_FOLLOWER`**, **refresh metadata and retry**; **idempotence** prevents duplicates
- **Unclean election** = out-of-sync replica becomes leader → available but **data lost**. **Off by default**
- Returning broker: **follower → truncate (leader epoch) → catch up → rejoin ISR → preferred leader back**

#### Good to add

- Unclean election is the **consistency vs availability** trade-off (payments: off; metrics/logs: maybe on)
- **Controlled shutdown** moves leadership first; rolling restarts **one broker at a time**
- Controller failure: **Raft quorum** elects a new one; needs a **majority**, so odd counts
- Watch **OfflinePartitionsCount = 0** and **ActiveControllerCount = 1**

#### One-line scripts

- "When a broker dies, the controller moves leadership of its partitions to in-sync replicas, and clients just refresh metadata and retry."
- "Unclean leader election trades data loss for availability, and it's off by default."
- "A controlled shutdown moves leadership away before the broker stops, so planned restarts are almost invisible."

### Interview answer

> "Brokers send heartbeats to the active controller, and if one misses them for `broker.session.timeout.ms`, the controller treats it as dead. For every partition that broker was leading, the controller elects a new leader from the in-sync replicas, bumps the leader epoch, removes the dead broker from the ISRs, and publishes the new metadata. Producers and consumers that were talking to the old leader get a not-leader error, refresh their metadata and retry against the new leader. With idempotence enabled, those retries don't create duplicates, so failover usually takes a few seconds and loses nothing acknowledged. Choosing from the ISR is a clean election. If no in-sync replica is alive, Kafka by default keeps the partition offline rather than electing an out-of-sync replica, because `unclean.leader.election.enable` is false. Turning it on trades data loss for availability. When the failed broker comes back, it rejoins as a follower, truncates any divergent data using the leader epoch, catches up and rejoins the ISR, and preferred leader election later moves leadership back. For planned restarts, a controlled shutdown moves leadership off the broker first, so there's almost no downtime."

### Mistakes I made

### My questions

### Likely interview questions

- **How does Kafka detect a dead broker?** → Missed heartbeats to the controller, after `broker.session.timeout.ms`.
- **Who elects the new partition leader?** → The active controller.
- **Where does the new leader come from?** → The ISR, so no acknowledged data is lost.
- **What do producers do during failover?** → Get `NOT_LEADER_OR_FOLLOWER`, refresh metadata, retry. Idempotence prevents duplicates.
- **What is unclean leader election?** → Electing an out-of-sync replica when no ISR replica is alive. Available, but data is lost. Off by default.
- **When would you enable it?** → When availability matters more than losing some data (metrics, logs).
- **What happens when the failed broker returns?** → Follower, truncates via leader epoch, catches up, rejoins ISR, later regains preferred leadership.
- **What is controlled shutdown?** → Leadership is moved off the broker before it stops, so minimal unavailability.
- **What happens if the controller fails?** → The KRaft quorum elects a new active controller. A majority must be alive.
- **Which metrics show leadership problems?** → OfflinePartitionsCount (0) and ActiveControllerCount (exactly 1).

## 5.5 Putting it together: a durable setup and failure scenarios

### Explanation

Durability is a **chain**: **producer → broker → consumer**. One weak link breaks it. `acks=all` is useless if the topic has RF 1, and RF 3 is useless if the consumer commits before processing.

#### Broker / topic settings

```properties
default.replication.factor=3              # RF 3 for every topic
min.insync.replicas=2                     # acks=all needs 2 copies
unclean.leader.election.enable=false      # never elect an out-of-sync leader (default)
broker.rack=<zone>                        # spread replicas across zones
auto.create.topics.enable=false           # no surprise topics with weak settings
```

#### Producer settings

```properties
acks=all                                  # default since 3.0
enable.idempotence=true                   # default since 3.0, no duplicates on retry
retries=2147483647                        # default; retry until delivery.timeout.ms
delivery.timeout.ms=120000                # total time to keep trying (2 min)
max.in.flight.requests.per.connection=5   # ≤ 5 keeps ordering with idempotence
```

And in code: **check the send result** (callback or `get()`), don't fire and forget. Call **`flush()`/`close()`** on shutdown so buffered messages aren't lost.

#### Consumer settings

```properties
enable.auto.commit=false                  # commit yourself
isolation.level=read_committed            # only if producers use transactions
```

**Process, then commit** (at-least-once), and make processing **idempotent** so the occasional repeat is harmless.

#### A note on disk flushing (fsync)

Kafka **doesn't fsync every message** by default. Writes go to the OS **page cache**, and the OS flushes later. Durability comes from **several replicas**, not from one disk sync. That's why replicas should be in **different zones** (`broker.rack`): a power cut on all three at once is what could lose unflushed data.

#### Failure scenarios (RF 3, min ISR 2, acks=all, idempotent producer)

| # | What fails | What happens | Data loss? |
|---|---|---|---|
| 1 | One **follower** broker | Drops out of ISR (ISR = 2). Writes and reads carry on | No |
| 2 | The **leader** broker | Controller elects a new leader from ISR in seconds. Producer gets `NOT_LEADER_OR_FOLLOWER`, retries; idempotence prevents duplicates | No |
| 3 | **Two** brokers | ISR = 1 < min ISR. `acks=all` writes fail with `NotEnoughReplicasException`. Reads still work | No |
| 4 | **All three** brokers | Partition offline until brokers return. Only risk: unflushed page cache if they all lose power together | Rare (use zones) |
| 5 | A **slow follower** | Holds back the HW until `replica.lag.time.max.ms` (30 s) drops it from ISR | No |
| 6 | **Whole zone** goes down | With rack awareness, other zones still hold copies; new leaders elected there | No |
| 7 | **Network split** isolates the leader | It can't reach followers, so `acks=all` writes fail there. Controller elects a new leader; the old one is **fenced** by the higher leader epoch | No |
| 8 | **Producer** crashes after send, before ack | On restart the app resends. Idempotence only covers one producer session, so use a **`transactional.id`** or idempotent consumers to avoid duplicates | No (maybe duplicate) |
| 9 | **Consumer** crashes after processing, before commit | Reprocessed after restart (at-least-once). Idempotent processing makes it harmless | No (maybe duplicate) |

**Same scenario 2 with `acks=1`:** the leader acknowledged messages the followers never got, so those messages are **lost**. That's the key contrast to give in an interview.

### Points to tell the interviewer

#### Must say

- Durability is a **chain**: producer + broker + consumer. The weakest link wins
- Broker/topic: **RF 3**, **min.insync.replicas 2**, **unclean leader election off**
- Producer: **`acks=all`** + **idempotence** + retries within **`delivery.timeout.ms`**, and **check send results**
- Consumer: **manual commit after processing** + **idempotent processing**
- **1 broker down → no impact. 2 down → writes stop, no loss.** Leader failure → new leader from ISR in seconds
- With **`acks=1`**, a leader crash **loses** messages the followers didn't get

#### Good to add

- **Rack awareness** (`broker.rack`): survive a zone outage
- **`auto.create.topics.enable=false`** so topics don't appear with RF 1
- Kafka **doesn't fsync each message**; it relies on replicas, so spread them across zones
- **Network split:** the old leader is **fenced** by the leader epoch
- Idempotence covers **one producer session**; across restarts use a **`transactional.id`** or idempotent consumers
- **`flush()`/`close()`** the producer on shutdown

#### One-line scripts

- "For durability I use RF 3, min ISR 2, `acks=all` with idempotence, unclean election off, and consumers that commit after processing."
- "That setup survives any single broker failure with no impact, and with two down it stops writes rather than losing data."
- "Kafka's durability comes from replication across zones, not from fsyncing every message."

### Interview answer

> "I think of durability as a chain across the producer, the brokers and the consumer. On the broker side I'd use replication factor 3, `min.insync.replicas` 2, unclean leader election disabled, and `broker.rack` so replicas sit in different availability zones. On the producer side, `acks=all` with idempotence enabled, retries bounded by `delivery.timeout.ms`, and the application actually checks the send result instead of firing and forgetting. On the consumer side, auto-commit off, commit only after processing, and processing that's idempotent so a replay is harmless. With that setup, losing one broker has no impact: if it was a leader, the controller elects a new one from the ISR within seconds and producers retry without duplicates. Losing two brokers makes `acks=all` writes fail with `NotEnoughReplicasException`, but nothing acknowledged is lost and reads keep working. The contrast is `acks=1`, where a leader crash loses whatever the followers hadn't copied. Kafka doesn't fsync every message, it relies on having several replicas, which is why spreading them across zones matters."

### Mistakes I made

### My questions

### Likely interview questions

- **How would you configure Kafka so no message is lost?** → RF 3, min ISR 2, unclean election off, `acks=all` + idempotence, check send results, consumers commit after processing.
- **RF 3, min ISR 2: one broker dies. Impact?** → None. If it was a leader, a new one is elected from the ISR and producers retry.
- **Two brokers die?** → `acks=all` writes fail (`NotEnoughReplicasException`), reads work, no data lost.
- **Leader dies with `acks=1`?** → Messages the followers hadn't copied are lost.
- **Does Kafka fsync every message?** → No. It relies on replication; spread replicas across zones.
- **Why disable `auto.create.topics.enable`?** → Auto-created topics can get weak defaults (e.g. RF 1).
- **What happens in a network partition that isolates the leader?** → Its `acks=all` writes fail, a new leader is elected, the old one is fenced by the leader epoch.
- **Producer crashes and resends after restart. Duplicates?** → Possibly; idempotence is per session. Use a `transactional.id` or idempotent consumers.
- **Consumer crashes after processing but before committing?** → The batch is reprocessed; idempotent processing makes it harmless.
- **Why is durability "a chain"?** → Producer, broker and consumer settings all matter; one weak link loses data.
