# from pymongo import collection
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import *

from config.spark_config import SparkConnect
from typing import Dict
from config.database_config import get_spark_config
from databases.mongodb_connect import MongoConnect
from databases.mysql_connect import MysqlConnect
from pyspark.sql import *
class SparkWireDataBases:
    def __init__(self, spark : SparkSession, db_config : Dict): # type input vs type Output

        self.spark = spark
        self.db_config = db_config #get_database_config


    def spark_write_mysql(self, df_write : DataFrame, table_name : str, jdbc_url : str, config: Dict, mode: str = "overwrite"):
        #pyhton cursor add column spark_write to mysql
        with MysqlConnect(config["host"], config["port"], config["user"],
                          config["password"]) as mysql_client:
            connection, cursor = mysql_client.connection, mysql_client.cursor
            database = "github_data"
            connection.database = database
            # cursor.execute(f"ALTER TABLE {table_name} ADD COLUMN Spark_temp varchar(255)") #add column spark Spark_temp(spark write)
            cursor.execute(f"""
                SELECT COUNT(*) 
                FROM information_schema.columns 
                WHERE table_schema = '{database}' 
                AND table_name = '{table_name}' 
                AND column_name = 'Spark_temp'
            """)

            if cursor.fetchone()[0] == 0:
                cursor.execute(f"ALTER TABLE {table_name} ADD COLUMN Spark_temp VARCHAR(255)")
                connection.commit()
                print("----- Added column Spark_temp to MySQL")
            else:
                print("----- Column Spark_temp already exists, skipping ADD")
            connection.commit()
            print("-----add column spark_temp to mysql----------- ")
            mysql_client.close()

        df_write.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", table_name) \
            .option("user", config["user"]) \
            .option("password", config["password"]) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .mode(mode) \
            .save()
        print(f"------spark write data to mysql table: {table_name} susees")


    def validate_spark_mysql(self, df_write : DataFrame, table_name :str, jdbc_url : str, config : Dict):

        query = f"(SELECT * FROM {table_name} WHERE Spark_temp = 'spark_write') AS spark_write"

        df_read = self.spark.read \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", query)\
            .option("user", config["user"]) \
            .option("password", config["password"]) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .load()


        def subtract_dataframe(df_spark_write: DataFrame, df_read_database: DataFrame):
            #subtract df_write vs df_read
            resulf = df_spark_write.exceptAll(df_read_database) #excepAll don't drop duplicates record
            print(f"--------------record missing:{resulf.count()}")

            if not resulf.isEmpty():   #write record missing in mysql
                resulf.write \
                    .format("jdbc") \
                    .option("url", jdbc_url) \
                    .option("dbtable", table_name) \
                    .option("user", config["user"]) \
                    .option("password", config["password"]) \
                    .option("driver", "com.mysql.cj.jdbc.Driver") \
                    .mode('append')  \
                    .save()
        if df_write.count() == df_read.count():
            print(f"------validate {df_read.count()} records in mysql susees")
            subtract_dataframe(df_read, df_write)
        else:
            print(f"-----spark INSERTED missing records in mysql")
            subtract_dataframe(df_write, df_read)


        with MysqlConnect(config["host"], config["port"], config["user"],
                          config["password"]) as mysql_client:
            connection, cursor = mysql_client.connection, mysql_client.cursor
            database = "github_data"
            connection.database = database
            cursor.execute(
                f"ALTER TABLE {table_name} DROP COLUMN Spark_temp")  # add column spark Spark_temp(spark write)

            connection.commit()
            print("-----Drop column spark_temp to mysql----------- ")
            mysql_client.close()





    def spark_write_mongodb(self, df_write : DataFrame, uri : str, db : str, collection : str, mode : str = "append"):

        try:
            df_write.write \
                .format("com.mongodb.spark.sql.DefaultSource") \
                .option("uri", uri) \
                .option("database", db) \
                .option("collection", collection) \
                .mode(mode) \
                .save()
            print(f"------ Spark write data to MongoDB table {collection}: success")
        except Exception as e:
            print(f"------ Spark write data to MongoDB table: failed with error: {str(e)}")
            raise





    def validate_spark_mongo(self, df_write : DataFrame, uri : str, database : str, collection : str, mode : str = "append"):
        query = {"spark_temp": "spark_write"}
        df_read = self.spark.read \
                    .format("com.mongodb.spark.sql.DefaultSource") \
                    .option("uri", uri) \
                    .option("database", database) \
                    .option("collection", collection) \
                    .option("pipeline", str([{"$match" : query}])) \
                    .load()

        df_read = df_read.select(
            col("user_id"),
            col("login"),
            col("gravatar_id"),
            col("url"),
            col("avatar_id"),
            col("spark_temp")
        )

        def subtract_dataframe(df_spark_write: DataFrame, df_read_database: DataFrame):

            resulf = df_spark_write.exceptAll(df_read_database)  # excepAll don't drop duplicates record
            print(f"--------------record missing:{resulf.count()} in mongo")

            if not resulf.isEmpty():  # write record missing in mysql
                    resulf.write \
                    .format("com.mongodb.spark.sql.DefaultSource") \
                    .option("uri", uri) \
                    .option("database", database) \
                    .option("collection", collection) \
                    .mode("append") \
                    .save()

            if df_write.count() == df_read.count():
                    print(f"------validate {df_read.count()} records in mongo susees")
                    subtract_dataframe(df_write, df_read)
            else:
                    print(f"-----spark INSERTED missing records in mongo")
                    subtract_dataframe(df_write, df_read)


        with MongoConnect(uri, database) as mongo_client:
               mongo_client.db.users.update_many({}, {"$unset" : {"spark_temp": ""}})



    def write_all_database(self, df : DataFrame, mode : str = "append"):
        self.spark_write_mysql(
            df,
            self.db_config["mysql"]["table"],
            self.db_config["mysql"]["jdbc_url"],
            self.db_config["mysql"]["config"],
            mode
        )
        self.spark_write_mongodb(
            df,
            self.db_config["mongo"]["uri"],
            self.db_config["mongo"]["db"],
            self.db_config["mongo"]["collection"],
            mode
        )

        print("-----------write to mongo and mysql sucsess--------!!!!!!!!!!!!")



    def validate_all_databases(self, df_write : DataFrame, mode : str = "append"):
        self.spark_write_mysql(
            df_write,
            self.db_config["mysql"]["table"],
            self.db_config["mysql"]["jdbc_url"],
            self.db_config["mysql"]["config"],
            mode

        )
        self.validate_spark_mongo(
            df_write,
            self.db_config["mongo"]["uri"],
            self.db_config["mongo"]["db"],
            self.db_config["mongo"]["collection"],
            mode
        )

        print("-----------Validate databases susses---------")







