"""Create immutable-by-convention daily input files or a portable archive."""

import argparse
import gzip
import io
from datetime import date, timedelta
from pathlib import Path

from src.generators.fleet import Settings, batch, encode


def files(day: date, cfg: Settings):
    buffers = {name: io.BytesIO() for name in ("groups", "vehicles", "trips", "maintenance")}
    writers = {k: gzip.GzipFile(fileobj=b, mode="wb", mtime=0) for k, b in buffers.items()}
    for name, row in batch(day, cfg):
        writers[name].write((encode(row) + "\n").encode())
    for name, writer in writers.items():
        writer.close()
        yield f"{day}/{name}.json.gz", buffers[name].getvalue()


def days(start: date, end: date):
    if start >= end:
        raise ValueError("Window must be [start,end) with start < end")
    for n in range((end - start).days):
        yield start + timedelta(days=n)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--sample", action="store_true")
    args = parser.parse_args()
    if not args.out:
        from src.initialize import storage

        client = storage()
    cfg = Settings.env()
    for day in days(args.start, args.end):
        for name, data in files(day, cfg):
            if args.sample:
                data = (Path("sample") / name).read_bytes()
            if args.out:
                path = args.out / name
                path.parent.mkdir(exist_ok=True, parents=True)
                path.write_bytes(data)
            else:
                client.put_object("fleet", "landing/" + name, io.BytesIO(data), len(data))
    print(f"Published [{args.start}, {args.end})")


if __name__ == "__main__":
    main()
