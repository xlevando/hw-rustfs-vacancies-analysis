import json
import pyarrow as pa
from kafka import KafkaConsumer
from catalog_setup import get_catalog

consumer = KafkaConsumer(
    "answers",
    bootstrap_servers="localhost:9092",
    group_id="iceberg-sink-llm-v3",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

catalog = get_catalog()
catalog.create_namespace_if_not_exists("streaming")

# Схема таблицы answers
schema = pa.schema([
    ("vacancy_id", pa.int64()),
    ("grade", pa.string()),
    ("work_format", pa.string()),
    ("model", pa.string()),
    ("answered_at", pa.string()),
])

if catalog.table_exists("streaming.answers_llm"):
    table = catalog.load_table("streaming.answers_llm")
else:
    table = catalog.create_table("streaming.answers_llm", schema=schema)

print("Consumer запущен, пишем в Iceberg...")
batch = []
BATCH_SIZE = 10

for msg in consumer:
    batch.append(msg.value)
    print(f"Получено: {msg.value['vacancy_id']}")

    if len(batch) >= BATCH_SIZE:
        arrow = pa.Table.from_pylist(batch, schema=schema)
        table.append(arrow)
        consumer.commit()
        print(f"Записано в Iceberg: {len(batch)} строк")
        batch = []

# При остановке - дописать остаток
if batch:
    arrow = pa.Table.from_pylist(batch, schema=schema)
    table.append(arrow)
    print(f"Записано в Iceberg (финал): {len(batch)} строк")