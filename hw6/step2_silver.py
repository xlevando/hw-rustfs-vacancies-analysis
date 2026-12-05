import os
import pandas as pd
import pyarrow as pa
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import MonthTransform
from catalog_setup import get_catalog

# 1- жёстко пересоздаём SparkSession  
try:
    spark.stop()
except:
    pass

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("silver_clean") \
    .config("spark.driver.memory", "6g") \
    .config("spark.driver.maxResultSize", "4g") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("maxResultSize:", spark.conf.get("spark.driver.maxResultSize"))

# 2- читаем Bronze и фильтруем В SPARK  
HERE = os.path.dirname(os.path.abspath(__file__))
bronze_path = os.path.join(HERE, "warehouse", "bronze", "vacancies_raw", "data")
df = spark.read.parquet(bronze_path)

# Отбор вакансий своего варианта: роли + C/C++
roles = ["Программист, разработчик", "Руководитель группы разработки"]
df = df.filter(F.col("role").isin(roles))

df = df.withColumn("text_all", F.lower(F.concat_ws(" ", F.col("name"), F.col("description"))))
patterns_find = r"c\+\+|cpp|си\+\+|\bc\b|\bси\b"
patterns_exclude = r"c#|c-sharp|си шарп|1c|1с|css|c-level|objective-c|java|python|php|ruby|golang|react|angular|vue|scala|kotlin|swift|android|ios|верстальщик|frontend|фронтенд|javascript|typescript"
df = df.filter(F.col("text_all").rlike(patterns_find) & ~F.col("text_all").rlike(patterns_exclude))

# 3- забираем в Pandas ТОЛЬКО отфильтрованное  
pdf = df.toPandas()
print(f"После фильтра в Spark: {len(pdf)} строк")

# 4- приведение типов (числа, даты)  
pdf["salary_from_num"] = pd.to_numeric(pdf["salary_from"], errors="coerce")
pdf["salary_to_num"] = pd.to_numeric(pdf["salary_to"], errors="coerce")
pdf["published_at_ts"] = pd.to_datetime(pdf["published_at"], errors="coerce")

# 5 - пересчёт зарплат "на руки"
# gross=1/true → вычитаем 13% НДФЛ; gross=0/пусто → считаем, что уже на руки.
pdf["salary_net"] = pdf["salary_to_num"].where(pdf["salary_to_num"].notna(), pdf["salary_from_num"])
gross_mask = pdf["gross"].fillna("").str.lower().isin(["1", "true", "да", "yes"])
pdf.loc[gross_mask, "salary_net"] = pdf.loc[gross_mask, "salary_net"] * 0.87

# 6- обработка навыков: строка → список  
# Аналогично ДЗ3: режем по запятой, убираем пробелы, приводим к нижнему регистру.
def parse_skills(s):
    if pd.isna(s): return []
    return [p.strip().lower() for p in str(s).split(";") if p.strip()]
pdf["skills"] = pdf["key_skills"].apply(parse_skills)
pdf["skills_str"] = pdf["skills"].apply(lambda x: ",".join(x))

# 7 -проверки качества (4 штуки)  
# проверка 1: зарплата в разумных пределах (10 000 - 2 000 000 руб.)
# ловим опечатки (1 руб., 100 руб.) и выбросы (10 млн), которые исказят медиану
before = len(pdf)
pdf = pdf[(pdf["salary_net"] >= 10000) & (pdf["salary_net"] <= 2000000)]
print(f"Проверка 1 (зарплата 10k-2M): {before} -> {len(pdf)}")

# проверка 2: дата публикации не из будущего
# ловим ошибки выгрузки когда дата публикации позже текущей даты
before = len(pdf)
pdf = pdf[pdf["published_at_ts"] <= pd.Timestamp.now()]
print(f"Проверка 2 (дата не из будущего): {before} -> {len(pdf)}")

# проверка 3: название вакансии не пустое
# без названия вакансия не несёт смысла и ломает фильтр по C/C++
before = len(pdf)
pdf = pdf[pdf["name"].fillna("").str.strip().str.len() > 0]
print(f"Проверка 3 (название не пустое): {before} -> {len(pdf)}")

# проверка 4: после парсинга навыков список не пуст
# вакансии без навыков не участвуют в статистике пар/троек, поэтому отбрасываем
before = len(pdf)
pdf = pdf[pdf["skills"].apply(len) > 0]
print(f"Проверка 4 (навыки не пусты): {before} -> {len(pdf)}")

# 8 - месяц для партиционирования  
pdf["month"] = pdf["published_at_ts"].dt.strftime("%Y-%m")

# 9 - запись в Silver с партиционированием по месяцу  
cols = ["vacancy_id", "name", "role", "area", "published_at_ts", "month",
        "salary_from_num", "salary_to_num", "salary_net", "currency", "gross",
        "experience", "schedule", "employment", "key_skills", "skills_str", "description", "url"]
silver_pdf = pdf[cols].copy()

silver_arrow = pa.Table.from_pandas(silver_pdf, preserve_index=False)

# понижаем timestamp ns -> us (Iceberg не поддерживает ns)
new_fields = []
for field in silver_arrow.schema:
    if pa.types.is_timestamp(field.type) and field.type.unit == "ns":
        new_fields.append(pa.field(field.name, pa.timestamp("us")))
    else:
        new_fields.append(field)
silver_arrow = silver_arrow.cast(pa.schema(new_fields))

catalog = get_catalog()
catalog.create_namespace_if_not_exists("silver")

# удаляем старую таблицу если есть чтобы не смешивать версии
if catalog.table_exists("silver.vacancies_clean"):
    catalog.drop_table("silver.vacancies_clean")

# партиционирование по месяцу публикации (MonthTransform)
partition_spec = PartitionSpec(
    PartitionField(
        source_id=silver_arrow.schema.get_field_index("published_at_ts"),
        field_id=1000,
        transform=MonthTransform(),
        name="published_month"
    )
)

catalog = get_catalog()
catalog.create_namespace_if_not_exists("silver")

# удаляем старую таблицу, если есть
if catalog.table_exists("silver.vacancies_clean"):
    catalog.drop_table("silver.vacancies_clean")

# создаём таблицу через транзакцию - PyIceberg сам разберётся с ID
with catalog.create_table_transaction(
    identifier="silver.vacancies_clean",
    schema=silver_arrow.schema
) as txn:
    with txn.update_spec() as update_spec:
        update_spec.add_field(
            source_column_name="published_at_ts",
            transform=MonthTransform(),
            partition_field_name="published_month"
        )

# загружаем таблицу и пишем данные
silver_table = catalog.load_table("silver.vacancies_clean")
silver_table.append(silver_arrow)

print(f"Silver записано строк: {len(silver_table.scan().to_arrow())}")
print(f"Партиции: {silver_table.spec()}")