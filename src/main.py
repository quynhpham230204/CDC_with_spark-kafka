import configparser

from databases.mysql_connect import MysqlConnect

from config.database_config import get_database_config

from databases.schema_manager import create_mysql_schema, create_mongodb_schema, validate_mongodb_schema

from databases.schema_manager import validate_schema

from databases.mongodb_connect import MongoConnect
from databases.schema_manager import validate_mongodb_schema


def main(config):

    # MYSQL
      with MysqlConnect(config["mysql"].host, config["mysql"].port, config["mysql"].user, config["mysql"].password) as mysql_client:
       connection,cursor = mysql_client.connection,mysql_client.cursor
       create_mysql_schema(connection, cursor)
       cursor.execute("INSERT INTO users(user_id, login, gravatar_id, url, avatar_id)  VALUES (%s, %s, %s, %s, %s  )",(1, "test", "", "https://www.google.com", "https://www.facebook.com"))

       validate_schema(cursor)
       mysql_client.connection.commit()



    #MONGO_db
       with MongoConnect(config["mongo"].uri, config["mongo"].db) as mongo_client:
            create_mongodb_schema(mongo_client.connect())

            mongo_client.db.users.insert_one({
                "user_id" : 1 ,
                "login " : "quynhpham",
                "gravatar_id" : "test_gravata_id",
                "url" :  "hppts/test_url",
                "avatar_url" : "test_avatar_url"
                                              })

            validate_mongodb_schema(mongo_client.connect())


#insert data in mysql and mongodb
if __name__ == "__main__":
    config = get_database_config()
    main(config)