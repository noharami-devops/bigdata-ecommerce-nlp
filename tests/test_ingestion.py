from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct

spark = (
    SparkSession.builder
    .appName("Ecommerce-Ingestion-Validation")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

path = "hdfs://namenode:9000/ecommerce/raw/reviews"

df = spark.read.parquet(path)

print("=" * 60)
print("INGESTION VALIDATION")
print("=" * 60)

total = df.count()

unique_reviews = df.select("review_id").distinct().count()

unique_products = df.select("product_id").distinct().count()

invalid_reviews = df.filter(
    col("review_id").isNull()
    | col("product_id").isNull()
    | col("text").isNull()
    | col("score").isNull()
    | (~col("score").between(1, 5))
).count()

duplicates = total - unique_reviews

print("Total reviews:", total)
print("Unique reviews:", unique_reviews)
print("Unique products:", unique_products)
print("Invalid reviews:", invalid_reviews)
print("Duplicate reviews:", duplicates)

print("\nDATA SCHEMA")
df.printSchema()

print("\nSAMPLE REVIEWS")
df.select(
    "review_id",
    "product_id",
    "score",
    "summary",
    "review_date"
).show(10, truncate=40)

print("\nSCORE DISTRIBUTION")
df.groupBy("score").count().orderBy("score").show()

print("\nKAFKA PARTITION DISTRIBUTION")
df.groupBy("kafka_partition").count().orderBy(
    "kafka_partition"
).show()

assert total == 1000, "Unexpected number of reviews"
assert invalid_reviews == 0, "Invalid reviews detected"
assert duplicates == 0, "Duplicate reviews detected"

print("=" * 60)
print("ALL INGESTION TESTS PASSED")
print("=" * 60)

spark.stop()