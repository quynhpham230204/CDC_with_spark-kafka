
import mysql.connector
from mysql.connector import  Error


class MysqlConnect:


    def __init__(self, host, port, user, password):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.config = {"host": host, "port": port, "user": user, "password": password}

    def connect(self):
        try:
            self.connection = mysql.connector.connect(**self.config)
            self.cursor = self.connection.cursor()
            print("--------------connected to mysql database--------------")
            return self.connection, self.cursor

        except Error as e:
            raise Exception(f'--------faild to conneect to mysql: {e}')  from e


    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection and self.connection.is_connected():
            self.connection.close()
            print("----------MYSQL connection is closed-----------")

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


