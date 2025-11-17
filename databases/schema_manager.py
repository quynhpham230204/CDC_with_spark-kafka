from pathlib import Path
from mysql.connector import Error
import pymongo
SQL_FILE_PATH = Path("../sql/schema.sql")


def create_mysql_schema(connection, cursor):
    database = "github_data"
    cursor.execute(f"DROP DATABASE IF exists   {database}")
    cursor.execute(f"CREATE DATABASE IF NOT Exists {database}")
    connection.commit() #Xac nhan thuc thi nhung cau lenh
    print("database Created")
    connection.database = database
    # cursor.execute(f"USE {database}")

    try:
        with open(SQL_FILE_PATH) as file:
            sql_script = file.read()
            sql__command = [cmd.strip() for cmd in sql_script.split(";") if cmd.strip()]
            # tach ; moi Create table
            for cmd in sql__command:
                cursor.execute(cmd)
                print("---------excuted mysql command--------")

    except Error as e:
        connection.rollback()
        raise Exception(f"-----------failed to create -------------")


def validate_schema(cursor):
    cursor.execute("SHOW TABLES")
    # print(cursor.fetchall())
    tables = [row[0] for row in cursor.fetchall()]

    if "users" not  in tables or "repositories" not in tables:
        raise Exception(f"table {tables} dont exist")
    print("-------------validate table suscess-------------")

    cursor.execute("SELECT * FROM users where user_id = 1")
    user = cursor.fetchone()
    if not user:
        raise Exception(f"user not found")
    print("--------------validate schema  suscess")


def create_mongodb_schema(db):
    db.drop_collection("users")
    db.create_collection("users", validator={
        "$jsonSchema" : {
            "bsonType": "object",
            "required": ["user_id"],
            "properties": {
                "user_id": {
                    "bsonType": "int",
                },
                "login": {
                    "bsonType": "string",
                },
                "gravatar_id":{
                    "bsonType": "string",
                },
                "url":{
                    "bsonType": "string",
                },
                "avatar_url":{
                    "bsonType": "string"
                }
            }
        }
    })

    print("--------------create collection user in mongo  suscess")


def validate_mongodb_schema(db):
    collections = db.list_collection_names()
    print(f"----------collection{collections}")
    users = db.users.find({"user_id" : 1 })
    if "users" not in collections:
        raise ValueError(f"---------------collection {collections} dont exist")
    if not users:
        raise Exception(f"user not found")





