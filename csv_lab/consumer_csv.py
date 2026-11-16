from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    group_id="csv-group",
    auto_offset_reset="latest",
    enable_auto_commit=True,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: v.decode("utf-8") if v else ""
)

print("Consumer started and waiting for transactions...")

count = 0
running_total = 0.0

try:
    for msg in consumer:
        count += 1
        row = msg.value
        parts = row.split(",")
        if len(parts) >= 3:
            try:
                running_total += float(parts[2])
            except ValueError:
                pass

        print(f"Received #{count} [p{msg.partition}, offset {msg.offset}]: {row} (Total so far: ${running_total:.2f})")

except KeyboardInterrupt:
    print("\nConsumer stopped.")
finally:
    consumer.close()
    print(f"Closed and total transactions read: {count}")