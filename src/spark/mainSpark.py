from IPython.core.debugger import decorate_fn_with_doc
from pyspark.sql import SparkSession
from pyspark.sql import *
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructField, StructType, LongType, StringType, IntegerType

from config.database_config import get_spark_config
from config.spark_config import SparkConnect
from src.spark.spark_write_data import SparkWireDataBases

def main():

    jars = [
        "mysql:mysql-connector-java:8.0.33",
        "org.mongodb.spark:mongo-spark-connector_2.12:3.0.1"
    ]
    spark_connect = SparkConnect(
        app_name="QUynh",
        master_url= "local[*]",
        executor_memory="2g",
        executor_cores=1,
        num_executors=1,
        jar_packages=jars,
        log_level="INFO"
    )


    schema =  StructType([
        StructField("actor",  StructType([
            StructField("id", IntegerType(), True),
            StructField("login", StringType(), True),
            StructField("gravatar_id", StringType(), True),
            StructField("url", StringType(), True ),
            StructField("avatar_url", StringType(), True),
        ]), True),

        StructField("repo", StructType([
            StructField("id", LongType(), False),
            StructField("name", StringType(), True),
            StructField('url', StringType(), True),

        ]), True)

    ])


    df = spark_connect.spark.read.schema(schema).json("C:/Users/ADMIN/PycharmProjects/PythonProject/PythonProject1/Data/2015-03-01-17.json")

    df_write_table = (df.withColumn("spark_temp", lit("spark_write")).
    select(       #Data frame
        col("actor.id").alias("user_id"),
        col("actor.login").alias("login"),
        col("actor.gravatar_id").alias("gravatar_id"),
        col("actor.url").alias("url"),
        col("actor.avatar_url").alias("avatar_id"),
        col("spark_temp")
    ))




    spark_configs = get_spark_config()
    df_write = SparkWireDataBases(spark_connect.spark, spark_configs)
    # df_write.spark_write_mysql(
    #     df_write_table,
    #     table_name=spark_configs["mysql"]["table"],
    #     jdbc_url=spark_configs["mysql"]["jdbc_url"],
    #     config=spark_configs["mysql"]["config"]
    # )
    #
    # df_write.spark_write_mongodb(df_write_table, spark_configs["mongo"]["uri"], spark_configs["mongo"]["db"], spark_configs["mongo"]["collection"],)
    df_write.write_all_database(df_write_table)


    #validate spark
    # df_write.validate_spark_mysql(df_write_table,spark_configs["mysql"]["table"], spark_configs["mysql"]["jdbc_url"], spark_configs["mysql"]["config"])
    # df_write.validate_spark_mongo(df_write_table, spark_configs["mongo"]["uri"], spark_configs["mongo"]["db"], spark_configs["mongo"]["collection"])

    df_write.validate_all_databases(df_write_table)


if __name__ == "__main__":
    main()