import os
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=str.encode,
    value_serializer=str.encode
)

csv_path = os.path.join(os.path.dirname(__file__), "data", "transactions.csv")

print("Producer started and reading transactions.csv...")

count = 0
try:
    with open(csv_path, "r") as file:
        header = file.readline()  
        for line in file:
            row = line.strip()
            if not row:
                continue

            parts = row.split(",")
            user_id = parts[1]  

            producer.send("transactions", key=user_id, value=row)
            count += 1
            print(f"Sent #{count} (User {user_id}): {row}")
            time.sleep(0.8)

except KeyboardInterrupt:
    print("\nProducer stopped.")
finally:
    producer.flush()
    producer.close()
    print(f"Done! total transactions I sent: {count}")