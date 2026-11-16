#  Part I — Kafka Streaming with CSV Data

This lab introduces **Kafka streaming using CSV data**.
CSV rows are streamed line by line and treated as individual Kafka messages.

Kafka does not interpret CSV structure — it only stores bytes.

---

##  Objectives

By the end of this lab, you should understand:

- How CSV data is streamed into Kafka
- How Kafka handles unstructured data
- How offsets and consumer groups work
- How partitions affect ordering and parallelism

---

##  Dataset

You are given a CSV file containing transaction data.

Tasks:
- Inspect the file
- Identify potential streaming issues
- Decide how each row maps to a Kafka message

---

## Tasks

### Task 1 — Kafka Setup
- Start Kafka using Docker
- Verify the broker is running

---

### Task 2 — Topic Design
- Design a topic for CSV streaming
- Choose:
  - Topic name
  - Number of partitions
- Justify your choices

---

### Task 3 — CSV Producer (Python)
- Implement a Python producer that:
  - Reads the CSV file
  - Sends **one row = one message**
  - Streams rows gradually (not all at once)

---

### Task 4 — CSV Consumer (Python)
- Implement a Python consumer that:
  - Reads messages from Kafka
  - Prints raw CSV rows
  - Tracks offsets

---

### Task 5 — Offsets & Replay
- Restart consumers
- Observe replay behavior
- Change consumer groups

---

### Task 6 — Consumer Groups
- Run multiple consumers in the same group
- Observe message distribution
- Increase partitions and repeat

---

### Task 7 — Ordering Guarantees
- Verify ordering within a partition
- Break ordering using multiple partitions
- Explain observed behavior

---

## Reflection Questions & Answers

1. **Why does Kafka not care about CSV structure?**
   - Kafka is fundamentally a byte-in, byte-out distributed commit log. Brokers treat messages as opaque arrays of bytes (`bytes`) and do not interpret formats, column delimitations, or types.
   - Parsing, deserialization, and schema enforcement are completely decoupled from storage and are left to the producer and consumer applications.

2. **What problems arise from CSV in streaming systems?**
   - **Lack of types:** All values are transmitted as plain text strings, forcing consumers to guess or manually cast datatypes at runtime.
   - **Brittle schema evolution:** If columns are added, removed, or reordered without explicit coordination, downstream consumer parsing immediately breaks.
   - **No schema metadata in messages:** Unlike JSON or Avro, each row does not contain field names or metadata. Escaped commas, quotes, or missing delimiters can easily corrupt data extraction.

3. **Why are offsets critical?**
   - Offsets provide deterministic, sequential positioning within each partition.
   - They allow consumers to track exact read progress and commit it to Kafka (`__consumer_offsets`), ensuring reliable restarts (at-least-once or at-most-once semantics).
   - Offsets enable replayability: consumers can rewind back to offset 0 to reprocess historical events without altering the Kafka cluster.

---

## Deliverables & Key Observations

- **Producer (`producer_csv.py`):**
  - Reads `transactions.csv` line by line.
  - Uses `user_id` as the message key, ensuring all transactions for a given user are routed to the exact same partition.
  - Streams rows with a steady delay (`time.sleep(0.8)`) to simulate real-time production.

- **Consumer (`consumer_csv.py`):**
  - Consumes messages from the `transactions` topic.
  - Tracks partition numbers, message offsets, transaction count, and running total spend.
  - Handles `None` keys gracefully and blocks waiting for incoming live events.

- **Observations on Partitions, Consumer Groups, and Ordering:**
  - **Ordering Guarantees:** Kafka guarantees strict FIFO ordering **only within a single partition**. By partitioning on `key=user_id`, per-user transaction order is guaranteed, while distinct users are distributed across partitions for parallel processing.
  - **Replay Behavior:** Setting `auto_offset_reset="earliest"` or changing `group_id` allows the consumer to replay all historical transactions from offset 0. Setting `auto_offset_reset="latest"` enables live monitoring without historical backlog replay.

