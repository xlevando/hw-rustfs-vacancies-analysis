import os
from itertools import combinations

import pyarrow as pa
from catalog_setup import get_catalog
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

# 1- sparkSession  
try:
    spark.stop()
except:
    pass

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("gold") \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 2- читаем Silver  
catalog = get_catalog()
silver = catalog.load_table("silver.vacancies_clean")
silver_pdf = silver.scan().to_arrow().to_pandas()

df = spark.createDataFrame(silver_pdf)
df = df.withColumn("skills", F.split(F.col("skills_str"), ","))   # ← запятая, не ;

# STOP_SKILLS (как в mapper.py из ДЗ3) + вариант с латинской c
STOP_SKILLS = {"c", "c++", "c/c++", "cpp", "си", "си++", "cи"}

df = df.withColumn(
    "skills",
    F.array_except(
        F.col("skills"),
        F.array([F.lit(s) for s in STOP_SKILLS])
    )
)
df = df.filter(F.size(F.col("skills")) > 0)

# 3- генерируем все комбинации навыков (1..3)  
def all_combinations(skills, max_size=3):
    if not skills:
        return []
    out = []
    for r in range(1, max_size + 1):
        for combo in combinations(sorted(set(skills)), r):
            out.append("&".join(combo))
    return out

comb_udf = F.udf(all_combinations, ArrayType(StringType()))
df_exploded = df.withColumn("skill_stack", F.explode(comb_udf(F.col("skills"))))

# 4- агрегация: количество + медиана  
gold = (
    df_exploded
      .groupBy("skill_stack")
      .agg(
          F.count("*").alias("vacancy_count"),
          F.percentile_approx("salary_net", 0.5).alias("median_salary")
      )
      .filter(F.col("vacancy_count") >= 10)    # порог из ТЗ (потом поменяем на 10)
)

# 5- Запись в Gold  
gold_arrow = pa.Table.from_pandas(gold.toPandas(), preserve_index=False)

new_fields = []
for field in gold_arrow.schema:
    if pa.types.is_timestamp(field.type) and field.type.unit == "ns":
        new_fields.append(pa.field(field.name, pa.timestamp("us")))
    else:
        new_fields.append(field)
gold_arrow = gold_arrow.cast(pa.schema(new_fields))

catalog.create_namespace_if_not_exists("gold")
if catalog.table_exists("gold.salary_by_skills_v10"):
    catalog.drop_table("gold.salary_by_skills_v10")
gold_table = catalog.create_table("gold.salary_by_skills_v10", schema=gold_arrow.schema)
gold_table.append(gold_arrow)

print(f"Gold записано строк: {len(gold_table.scan().to_arrow())}")