from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from catalog_setup import get_catalog

try:
    spark.stop()
except:
    pass

spark = SparkSession.builder.master("local[*]").appName("check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

catalog = get_catalog()
gold = catalog.load_table("gold.salary_by_skills")
df = spark.createDataFrame(gold.scan().to_arrow().to_pandas())

print("=== Топ-10 одиночных навыков ===")
df.filter(~F.col("skill_stack").contains("&")) \
  .orderBy(F.col("vacancy_count").desc()).show(10, truncate=False)

print("=== Топ-10 пар ===")
df.filter(F.col("skill_stack").rlike("^[^&]+&[^&]+$")) \
  .orderBy(F.col("vacancy_count").desc()).show(10, truncate=False)

print("=== Топ-10 троек ===")
df.filter(F.col("skill_stack").rlike("^[^&]+&[^&]+&[^&]+$")) \
  .orderBy(F.col("vacancy_count").desc()).show(10, truncate=False)