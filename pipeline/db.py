import psycopg2


def connect():
    return psycopg2.connect(host="127.0.0.1", port=5434, user="stream", password="stream", dbname="streaming")
