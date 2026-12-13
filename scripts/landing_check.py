import sys
from datetime import date

from src.generators.landing import days
from src.initialize import storage


def validate(client, start, end):
    for day in days(start, end):
        for dataset in ("groups", "vehicles", "trips", "maintenance"):
            key = f"landing/{day}/{dataset}.json.gz"
            obj = client.stat_object("fleet", key)
            if obj.size < 20 or not obj.etag:
                raise ValueError(f"Truncated or unidentifiable object {key}")
            print(key, obj.size, obj.etag)


if __name__ == "__main__":
    validate(storage(), *(date.fromisoformat(x) for x in sys.argv[1:]))
