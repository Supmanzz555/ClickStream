"""Spark Streaming Job — local[2] mode.

Reads from Redpanda (Kafka API), parses, filters, sessionizes,
and writes to PostgreSQL.
"""

import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_date, window, count, countDistinct,
    min as spark_min, max as spark_max, avg as spark_avg,
    sum as spark_sum, when, lit, concat, approx_count_distinct,
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    BooleanType, TimestampType, DoubleType,
)


KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
POSTGRES_URL = os.environ["POSTGRES_URL"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", IntegerType()),
    StructField("session_id", StringType()),
    StructField("page", StringType()),
    StructField("product_id", IntegerType()),
    StructField("category", StringType()),
    StructField("price", DoubleType()),
    StructField("revenue", DoubleType()),
    StructField("action", StringType()),
    StructField("device", StringType()),
    StructField("channel", StringType()),
    StructField("duration_ms", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("bot", BooleanType()),
    StructField("user_tier", StringType()),
    StructField("member_since_days", IntegerType()),
])


JARS = ("/app/spark-kafka.jar,/app/kafka-clients.jar,/app/spark-token.jar,"
        "/app/commons-pool2.jar,/app/postgresql.jar,/app/hadoop-aws.jar,"
        "/app/aws-sdk-bundle.jar")


S3_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
S3_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
S3_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin")


def create_spark():
    return (SparkSession.builder
        .appName("ClickstreamPipeline")
        .master("local[2]")
        .config("spark.jars", JARS)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate())


def read_stream(spark):
    return (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", "clickstream.raw")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("ts", col("timestamp").cast(TimestampType()))
        .withColumn("event_date", to_date(col("ts"))))


def write_bronze(df, epoch_id):
    df.write \
        .mode("append") \
        .format("parquet") \
        .partitionBy("event_date") \
        .option("path", "s3a://bronze/clickstream") \
        .save()


def write_raw(df, epoch_id):
    write_bronze(df, epoch_id)
    df.write \
        .mode("append") \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "public.raw_events") \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .option("truncate", "false") \
        .save()


def sessionize(df):
    return (df
        .filter(~col("bot"))
        .filter(col("duration_ms").between(100, 600000))
        .filter(col("user_id").isNotNull())
        .withWatermark("ts", "30 minutes")
        .groupBy(
            col("user_id"),
            col("user_tier"),
            col("device"),
            col("channel"),
            window(col("ts"), "30 minutes", "15 minutes"),
        )
        .agg(
            count("*").alias("events_in_session"),
            spark_min(col("ts")).alias("session_start"),
            spark_max(col("ts")).alias("session_end"),
            approx_count_distinct("page").alias("unique_pages"),
            spark_sum("price").alias("cart_value"),
            spark_sum("revenue").alias("revenue"),
            count(when(col("action") == "purchase", 1)).alias("purchases"),
        )
        .withColumn("session_id",
                    concat(col("user_id").cast(StringType()), lit("_"),
                           col("window.start").cast(StringType())))
        .withColumn("session_duration_ms",
                    (col("session_end").cast("long") - col("session_start").cast("long")) * 1000))


def write_sessions(df, epoch_id):
    df.select(
        "session_id", "user_id", "user_tier", "device", "channel",
        "session_start", "session_end", "session_duration_ms",
        "events_in_session", "unique_pages", "cart_value", "revenue", "purchases",
    ).write \
        .mode("append") \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "public.sessions") \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .save()


def write_metrics(df, epoch_id):
    metrics = df.agg(
        countDistinct("user_id").alias("active_users"),
        count("*").alias("total_sessions"),
        spark_avg("session_duration_ms").alias("avg_session_duration_ms"),
        spark_avg("cart_value").alias("avg_cart_value"),
        spark_sum(when(col("purchases") > 0, 1).otherwise(0)).alias("purchases"),
        spark_sum("revenue").alias("total_revenue"),
    ).withColumn("metric_time", lit(datetime.now().isoformat()))

    metrics.write \
        .mode("overwrite") \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "public.realtime_metrics") \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .save()


def write_combined(df, epoch_id):
    write_sessions(df, epoch_id)
    write_metrics(df, epoch_id)


def write_user_features(df, epoch_id):
    features = (df
        .filter(~col("bot"))
        .filter(col("user_id").isNotNull())
        .groupBy("user_id")
        .agg(
            count("*").alias("total_events"),
            approx_count_distinct("session_id").alias("total_sessions"),
            spark_sum("revenue").alias("total_revenue"),
            count(when(col("action") == "purchase", 1)).alias("purchases"),
            count(when(col("action") == "add_to_cart", 1)).alias("cart_adds"),
            approx_count_distinct("device").alias("devices_used"),
            spark_min(col("ts")).alias("first_event_at"),
            spark_max(col("ts")).alias("last_event_at"),
        )
        .withColumn("computed_at", lit(datetime.now().isoformat())))

    rows = features.collect()
    if not rows:
        return

    import psycopg2
    from psycopg2.extras import execute_values

    db_host = POSTGRES_URL.split("//")[1].split(":")[0]
    conn = psycopg2.connect(
        host=db_host, port=5432, dbname="warehouse",
        user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS user_features (
            user_id INTEGER PRIMARY KEY,
            total_events BIGINT NOT NULL DEFAULT 0,
            total_sessions BIGINT NOT NULL DEFAULT 0,
            total_revenue DOUBLE PRECISION DEFAULT 0,
            purchases BIGINT NOT NULL DEFAULT 0,
            cart_adds BIGINT NOT NULL DEFAULT 0,
            devices_used BIGINT NOT NULL DEFAULT 0,
            first_event_at TIMESTAMP,
            last_event_at TIMESTAMP,
            purchase_propensity DOUBLE PRECISION DEFAULT 0,
            avg_events_per_session DOUBLE PRECISION DEFAULT 0,
            computed_at TEXT
        )
    """)
    conn.commit()

    values = []
    for r in rows:
        values.append((
            int(r.user_id), int(r.total_events), int(r.total_sessions),
            float(r.total_revenue), int(r.purchases), int(r.cart_adds),
            int(r.devices_used),
            r.first_event_at, r.last_event_at,
            str(r.computed_at),
        ))

    execute_values(cur, """
        INSERT INTO user_features
            (user_id, total_events, total_sessions, total_revenue,
             purchases, cart_adds, devices_used,
             first_event_at, last_event_at, computed_at)
        VALUES %s
        ON CONFLICT (user_id) DO UPDATE SET
            total_events = user_features.total_events + EXCLUDED.total_events,
            total_sessions = user_features.total_sessions + EXCLUDED.total_sessions,
            total_revenue = user_features.total_revenue + EXCLUDED.total_revenue,
            purchases = user_features.purchases + EXCLUDED.purchases,
            cart_adds = user_features.cart_adds + EXCLUDED.cart_adds,
            devices_used = GREATEST(user_features.devices_used, EXCLUDED.devices_used),
            first_event_at = LEAST(user_features.first_event_at, EXCLUDED.first_event_at),
            last_event_at = GREATEST(user_features.last_event_at, EXCLUDED.last_event_at),
            computed_at = GREATEST(user_features.computed_at, EXCLUDED.computed_at)
    """, values)

    conn.commit()

    cur.execute("""
        UPDATE user_features SET
            purchase_propensity = CASE
                WHEN total_sessions > 0 AND purchases::float / total_sessions > 1.0 THEN 1.0
                WHEN total_sessions > 0 THEN purchases::float / total_sessions
                ELSE 0.0 END,
            avg_events_per_session = CASE
                WHEN total_sessions > 0 THEN total_events::float / total_sessions
                ELSE 0.0 END
    """)
    conn.commit()

    cur.close()
    conn.close()


def main():
    spark = create_spark()
    print("Spark session created (local[2])")

    raw = read_stream(spark)
    print("Redpanda stream initialized")

    sessions = sessionize(raw)

    raw_query = (raw
        .writeStream
        .foreachBatch(write_raw)
        .outputMode("append")
        .option("checkpointLocation", "s3a://checkpoints/raw")
        .trigger(processingTime="30 seconds")
        .start())

    session_query = (sessions
        .writeStream
        .foreachBatch(write_combined)
        .outputMode("update")
        .option("checkpointLocation", "s3a://checkpoints/sessions")
        .trigger(processingTime="30 seconds")
        .start())

    features_query = (raw
        .writeStream
        .foreachBatch(write_user_features)
        .outputMode("update")
        .option("checkpointLocation", "s3a://checkpoints/features")
        .trigger(processingTime="60 seconds")
        .start())

    print("Streaming queries started (raw, sessions, ml_features).")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
