#  Part II — Kafka Streaming with JSON Data

This lab builds on the CSV lab and introduces **structured JSON events**.

JSON is self-describing and closer to real-world streaming systems.

---

## Objectives

By the end of this lab, you should be able to:

- Stream structured JSON events
- Handle schema changes
- Design Kafka pipelines for real applications

---

## Tasks

### Task 1 — From CSV to JSON
- Convert CSV rows into JSON objects
- Decide field names and data types

---

### Task 2 — JSON Producer (Python)
- Implement a producer that:
  - Sends JSON messages
  - Ensures valid serialization
  - Handles malformed records

---

### Task 3 — JSON Consumer (Python)
- Parse JSON messages
- Extract fields
- Detect malformed events

---

### Task 4 — Schema Evolution
- Modify JSON structure
- Add and remove fields
- Observe consumer behavior

---

### Task 5 — Topic Derivation
- Create multiple topics:
  - Raw events
  - Filtered events
- Route messages accordingly

---

### Task 6 — Replay & Debugging
- Replay historical JSON data
- Debug incorrect events
- Use Kafka as an event log

---

## Reflection Questions & Answers

1. **Why is JSON better than CSV for streaming?**
   - **Self-describing & Explicit:** Each JSON event bundles keys with values, removing reliance on brittle column positional indices.
   - **Native data types:** Supports nested structures, numbers (`float`, `int`), booleans, and strings without manual string-parsing overhead.
   - **Resilience to evolution:** Consumers can safely extract desired fields (`event.get("field")`) without breaking if unknown fields are added or existing fields are reordered.

2. **What problems does schema evolution introduce?**
   - **Backward & forward compatibility:** If producers rename or delete fields, older consumer instances may crash or misinterpret default/null values.
   - **Data corruption without schema registries:** Without centralized schema validation (such as Confluent Schema Registry with Avro/Protobuf), malformed types (e.g. `"amount": "seven"`) can enter the topic and cause downstream consumer crashes.

3. **Why is Kafka often used as a source of truth?**
   - **Immutable append-only log:** Once written and acknowledged across replicas, event records cannot be altered or overwritten.
   - **Durable event sourcing:** Downstream databases, analytical stores, and caches can be rebuilt or re-indexed from scratch by simply replaying Kafka topics from offset 0.

---

## Deliverables & Schema Decisions

- **Schema Design:**
  ```json
  {
    "transaction_id": 1,
    "user_id": 103,
    "amount": 171.07,
    "timestamp": "2024-01-01 10:00:20"
  }
  ```
  - `transaction_id`: Integer identifier.
  - `user_id`: Integer / string identifier, used as the Kafka message `key` to preserve per-user transaction ordering across partitions.
  - `amount`: Floating point value for continuous balance calculations.
  - `timestamp`: Standard timestamp string for temporal event tracking.

- **Dirty Data & Error Handling:**
  - **Producer (`producer_json.py`):** Defensively validates row length and casts types before serializing. Malformed or unparseable lines are caught and logged rather than causing producer crashes.
  - **Consumer (`consumer_json.py`):** Checks event structure, validates numeric amounts, flags high-value transactions (`amount >= 350.0`), and maintains running transaction summaries.

