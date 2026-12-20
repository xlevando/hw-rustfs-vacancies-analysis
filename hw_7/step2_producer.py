import json
import time
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

batch = pd.read_csv("batch_150.csv")

for _, row in batch.iterrows():
    msg = {
        "vacancy_id": int(row["vacancy_id"]),
        "name": str(row["name"]),
        "description": str(row["description"]),
        "sent_at": datetime.now().isoformat(timespec="seconds"),
    }
    producer.send("vacancies", value=msg)
    print(f"Отправлено: {msg['vacancy_id']} — {msg['name'][:50]}")
    time.sleep(0.05)

producer.flush()
print("Все 150 вакансий отправлены")