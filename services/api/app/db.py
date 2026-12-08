import os

import psycopg
from psycopg.rows import dict_row

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ais:change-me@postgres:5432/ais")


def connect():
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)
