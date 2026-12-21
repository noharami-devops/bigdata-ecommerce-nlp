from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("BigData-Spark-HDFS-Test")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("SPARK VERSION:", spark.version)
print("SPARK MASTER:", spark.sparkContext.master)

df = spark.range(0, 10000, numPartitions=4)

print("PARTITIONS:", df.rdd.getNumPartitions())
print("TOTAL RECORDS:", df.count())

result = df.filter(col("id") % 2 == 0)

print("EVEN NUMBERS:", result.count())

path = "hdfs://namenode:9000/ecommerce/tests/spark-test"

result.write.mode("overwrite").parquet(path)

loaded = spark.read.parquet(path)

assert loaded.count() == 5000

loaded.show(5)

print("SPARK AND HDFS TEST SUCCESSFUL")

spark.stop()
