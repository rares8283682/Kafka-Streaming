import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "transactions-json",
    bootstrap_servers="localhost:9092",
    group_id="json-group",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else {}
)

print("JSON Consumer started and listening for events...")

count = 0
running_total = 0.0

try:
    for msg in consumer:
        count += 1
        event = msg.value
        if not isinstance(event, dict):
            print(f"Warning: Received invalid event format: {event}")
            continue

        amount = event.get("amount")
        user_id = event.get("user_id")

        if amount is None or not isinstance(amount, (int, float)):
            print(f"Skipping event with invalid amount: {event}")
            continue

        running_total += float(amount)
        note = " [HIGH VALUE]" if amount >= 350.0 else ""
        print(f"Event #{count} | User {user_id} spent ${amount:.2f}{note} | Total so far: ${running_total:.2f}")

except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    consumer.close()
    print(f"Processed {count} transactions and final sum: ${running_total:.2f}")
