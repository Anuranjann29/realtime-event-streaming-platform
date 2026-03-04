import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as _sum, count as _count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_TX = os.getenv("TOPIC_TRANSACTIONS")

PG_HOST = os.getenv("POSTGRES_HOST")
PG_PORT = os.getenv("POSTGRES_PORT")
PG_DB = os.getenv("POSTGRES_DB")
PG_USER = os.getenv("POSTGRES_USER")
PG_PASS = os.getenv("POSTGRES_PASSWORD")

tx_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

spark = SparkSession.builder.appName("KafkaSparkAgg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
      .option("subscribe", TOPIC_TX)
      .option("startingOffsets", "latest")
      .load())

parsed = (df.selectExpr("CAST(value AS STRING) as json_str")
            .select(from_json(col("json_str"), tx_schema).alias("e"))
            .select("e.*"))

agg = (parsed.withWatermark("event_time", "2 minutes")
       .groupBy(window(col("event_time"), "1 minute"), col("merchant"), col("status"))
       .agg(_count("*").alias("tx_count"), _sum("amount").alias("total_amount"))
       .select(col("window.start").alias("window_start"),
               col("window.end").alias("window_end"),
               "merchant", "status", "tx_count", "total_amount"))

def write_to_postgres(batch_df, batch_id):
    jdbc_url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
    props = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}
    batch_df.write.mode("append").jdbc(url=jdbc_url, table="transaction_agg_1m", properties=props)

query = (agg.writeStream.outputMode("append")
         .foreachBatch(write_to_postgres)
         .option("checkpointLocation", "/tmp/spark_checkpoint_tx_agg")
         .start())

query.awaitTermination()
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as _sum, count as _count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_TX = os.getenv("TOPIC_TRANSACTIONS")

PG_HOST = os.getenv("POSTGRES_HOST")
PG_PORT = os.getenv("POSTGRES_PORT")
PG_DB = os.getenv("POSTGRES_DB")
PG_USER = os.getenv("POSTGRES_USER")
PG_PASS = os.getenv("POSTGRES_PASSWORD")

tx_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

spark = SparkSession.builder.appName("KafkaSparkAgg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
      .option("subscribe", TOPIC_TX)
      .option("startingOffsets", "latest")
      .load())

parsed = (df.selectExpr("CAST(value AS STRING) as json_str")
            .select(from_json(col("json_str"), tx_schema).alias("e"))
            .select("e.*"))

agg = (parsed.withWatermark("event_time", "2 minutes")
       .groupBy(window(col("event_time"), "1 minute"), col("merchant"), col("status"))
       .agg(_count("*").alias("tx_count"), _sum("amount").alias("total_amount"))
       .select(col("window.start").alias("window_start"),
               col("window.end").alias("window_end"),
               "merchant", "status", "tx_count", "total_amount"))

def write_to_postgres(batch_df, batch_id):
    jdbc_url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
    props = {"user": PG_USER, "password": PG_PASS, "driver": "org.postgresql.Driver"}
    batch_df.write.mode("append").jdbc(url=jdbc_url, table="transaction_agg_1m", properties=props)

query = (agg.writeStream.outputMode("append")
         .foreachBatch(write_to_postgres)
         .option("checkpointLocation", "/tmp/spark_checkpoint_tx_agg")
         .start())

query.awaitTermination()
