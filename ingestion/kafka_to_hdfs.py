import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_date
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType
)


def parse_args():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-server",
        default="kafka:29092"
    )

    parser.add_argument(
        "--topic",
        default="ecommerce.reviews"
    )

    parser.add_argument(
        "--output",
        default="hdfs://namenode:9000/ecommerce/raw/reviews"
    )

    parser.add_argument(
        "--checkpoint",
        default="hdfs://namenode:9000/ecommerce/checkpoints/raw-ingestion"
    )

    parser.add_argument(
        "--once",
        action="store_true"
    )

    return parser.parse_args()


REVIEW_SCHEMA = StructType([
    StructField("review_id", LongType(), True),
    StructField("product_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("score", IntegerType(), True),
    StructField("summary", StringType(), True),
    StructField("text", StringType(), True),
    StructField("helpfulness_numerator", IntegerType(), True),
    StructField("helpfulness_denominator", IntegerType(), True),
    StructField("event_time", LongType(), True),
    StructField("review_date", StringType(), True),
    StructField("ingestion_time", StringType(), True)
])


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("Ecommerce-Kafka-HDFS-Ingestion")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("KAFKA TO HDFS STREAMING")
    print("Spark version:", spark.version)
    print("Kafka broker:", args.bootstrap_server)
    print("Kafka topic:", args.topic)
    print("Output:", args.output)
    print("Checkpoint:", args.checkpoint)
    print("=" * 60)

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            args.bootstrap_server
        )
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "5000")
        .option("failOnDataLoss", "true")
        .load()
    )

    parsed = kafka_stream.select(
        from_json(
            col("value").cast("string"),
            REVIEW_SCHEMA
        ).alias("review"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp")
    )

    reviews = parsed.select(
        "review.*",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp"
    )

    valid_reviews = (
        reviews
        .filter(col("review_id").isNotNull())
        .filter(col("product_id").isNotNull())
        .filter(col("text").isNotNull())
        .filter(col("score").between(1, 5))
        .withColumn(
            "review_date",
            to_date(col("review_date"))
        )
    )

    writer = (
        valid_reviews.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", args.output)
        .option("checkpointLocation", args.checkpoint)
        .option("compression", "snappy")
        .queryName("raw_reviews_ingestion")
    )

    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(
            processingTime="10 seconds"
        )

    query = writer.start()

    print("STREAMING QUERY STARTED")

    try:
        query.awaitTermination()

        print("Last progress:", query.lastProgress)
        print("INGESTION COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()