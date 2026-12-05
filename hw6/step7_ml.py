import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import HashingTF, Tokenizer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

try:
    spark.stop()
except:
    pass

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("ml_segment") \
    .config("spark.driver.memory", "6g") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

HERE = os.path.dirname(os.path.abspath(__file__))
bronze_path = os.path.join(HERE, "warehouse", "bronze", "vacancies_raw", "data")
df = spark.read.parquet(bronze_path)

# 1 - создаём метку (C/C++ или нет)  
text_all = F.lower(F.concat_ws(" ", F.col("name"), F.col("description")))
patterns_find = r"c\+\+|cpp|си\+\+|\bc\b|\bси\b"
patterns_exclude = r"c#|c-sharp|си шарп|1c|1с|css|c-level|objective-c|java|python|php|ruby|golang|react|angular|vue|scala|kotlin|swift|android|ios|верстальщик|frontend|фронтенд|javascript|typescript"

df = df.withColumn("label",
    F.when(text_all.rlike(patterns_find) & ~text_all.rlike(patterns_exclude), 1.0).otherwise(0.0)
)

#  2- признаки: текст описания  
df = df.withColumn("text", F.concat_ws(" ", F.col("name"), F.col("description")))
df = df.select("text", "label", "published_at")

#  3- разделение по времени  
df = df.withColumn("month", F.substring(F.col("published_at"), 1, 7))
months = [row[0] for row in df.select("month").distinct().orderBy("month").collect()]
test_months = months[-2:]   # два последних месяца
train_months = months[:-2]

print(f"Обучение: {train_months[0]} … {train_months[-1]} ({len(train_months)} мес.)")
print(f"Тест: {test_months}")

train_df = df.filter(F.col("month").isin(train_months))
test_df = df.filter(F.col("month").isin(test_months))

print(f"Train: {train_df.count()} строк, Test: {test_df.count()} строк")

#  4- Pipeline: Tokenizer  => HashingTF  => LogisticRegression  
tokenizer = Tokenizer(inputCol="text", outputCol="words")
hashingTF = HashingTF(inputCol="words", outputCol="features", numFeatures=1000)
lr = LogisticRegression(maxIter=10, regParam=0.01)

pipeline = Pipeline(stages=[tokenizer, hashingTF, lr])
model = pipeline.fit(train_df)

# 5 - оценка  
predictions = model.transform(test_df)
evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
auc = evaluator.evaluate(predictions)

correct = predictions.filter(F.col("label") == F.col("prediction")).count()
total = predictions.count()
accuracy = correct / total

print(f"\nAUC: {auc:.4f}")
print(f"Accuracy: {accuracy:.4f} ({correct}/{total})")