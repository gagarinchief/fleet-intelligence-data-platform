import os
import time

import psycopg


def connect():
    attempts = max(1, int(os.getenv("DB_ATTEMPTS", "4")))
    for attempt in range(attempts):
        try:
            return psycopg.connect(connect_timeout=5, options="-c timezone=UTC")
        except psycopg.OperationalError:
            if attempt == attempts - 1:
                raise
            time.sleep(min(2**attempt, 8))
