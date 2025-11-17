from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *



spark = SparkSession.\
        builder.\
        appName("streamingExampleWrite").\
        config('spark.jars.packages', 'org.mongodb.spark:mongo-spark-connector:10.1.1').\
        config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.0').\
        getOrCreate()


df = spark \
  .readStream \
  .format("kafka") \
  .option("startingOffsets", "earliest") \
  .option("kafka.bootstrap.servers", "localhost:9092") \
  .option("subscribe", "datdepzai") \
  .load()



schemaKafka = StructType([
    StructField("user_id", IntegerType(), True),
    StructField("login", StringType(), True),
    StructField("gravatar_id", StringType(), True),
    StructField("url", StringType(), True),
    StructField("avatar_id", StringType(), True),
    StructField("state", StringType(), True),
    StructField("log_timestamp", StringType(), True),
    ])



# data_decode = df.select(col("value").cast("string"))
# data = data_decode.select(from_json(col("value") , schemaKafka).alias("data")) \
#         .select("data.*")


data_decode = df.selectExpr("CAST(value AS STRING)")


data_decode.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start() \
    .awaitTermination()




















