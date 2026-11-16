import json
import os
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=str.encode,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

csv_path = os.path.join(os.path.dirname(__file__), "..", "csv_lab", "data", "transactions.csv")

print("JSON Producer started...")

count = 0
try:
    with open(csv_path, "r") as file:
        header = file.readline()
        for line in file:
            row = line.strip()
            if not row:
                continue

            parts = row.split(",")
            if len(parts) < 4:
                print(f"Skipping malformed row (too few fields): {row}")
                continue

            try:
                event = {
                    "transaction_id": int(parts[0]),
                    "user_id": int(parts[1]) if parts[1].isdigit() else parts[1],
                    "amount": float(parts[2]),
                    "timestamp": parts[3].strip()
                }
            except ValueError as err:
                print(f"Skipping unparseable row ({err}): {row}")
                continue

            key = str(event["user_id"])
            producer.send("transactions-json", key=key, value=event)
            count += 1
            print(f"Sent #{count}: User {event['user_id']} spent ${event['amount']:.2f}")
            time.sleep(0.8)

except KeyboardInterrupt:
    print("\nProducer stopped.")
finally:
    producer.flush()
    producer.close()
    print(f"Finished sending {count} JSON events.")