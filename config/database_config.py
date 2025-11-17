from dataclasses import dataclass

from dotenv import load_dotenv

import os

@dataclass
class MySQLConfig():
    host: str
    port : int
    user: str
    password: str
    database: str
    table: str = "users"


@dataclass
class MongoConfig():
    uri : str
    db : str
    collection : str = "users"


def get_database_config():     #get Env database
    load_dotenv()
    config = {
        "mysql" : MySQLConfig(
            host= os.getenv("MYSQL_HOST"),
            port = int(os.getenv("MYSQL_PORT")),
            user = os.getenv("MYSQL_USER"),
            password = os.getenv("MYSQL_PASSWORD"),
            database = os.getenv("MYSQL_DATABASE")
         ),

        "mongo" : MongoConfig(
            uri= os.getenv("MONGO_URI"),
            db= os.getenv("MONGO_DB_NAME"),
        )
    }
    return config

def get_spark_config():             # "jbdc:mysql://host:3306/yourdatabase

    db_config = get_database_config()
    return {
            "mysql" : {
                "table" : db_config["mysql"].table,
                "jdbc_url" : "jdbc:mysql://{}:{}/{}".format(db_config["mysql"].host,
                                                                    db_config["mysql"].port,
                                                                    db_config["mysql"].database),
                "config" : {
                    "host" : db_config["mysql"].host,
                    "port" : db_config["mysql"].port,
                    "user" : db_config["mysql"].user,
                    "password" : db_config["mysql"].password,
                    "database" : db_config["mysql"].database
                    }
                },

            "mongo" : {
                "uri" : db_config["mongo"].uri,
                "db" : db_config["mongo"].db,
                "collection" : db_config["mongo"].collection
            },


            # "redis" : {}
        }


if __name__ == '__main__':
    spark_conf = get_spark_config()
    print(spark_conf)



