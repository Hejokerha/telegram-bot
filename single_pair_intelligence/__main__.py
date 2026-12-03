"""Offline/admin CLI. Never starts a bot, reads credentials, or places orders."""
import argparse
import csv
import json
import time

from .engine import Engine


def main():
    parser = argparse.ArgumentParser(description="SPI isolated research archive")
    parser.add_argument("--db", required=True, help="Existing SPI_DB_PATH on persistent disk")
    parser.add_argument("action", choices=("status", "lab", "export"))
    parser.add_argument("--output", help="CSV output path for export")
    args = parser.parse_args()
    e = Engine(args.db)
    try:
        if args.action == "export":
            if not args.output:
                parser.error("--output is required for export")
            with open(args.output,"w",newline="",encoding="utf-8") as f:
                writer = csv.DictWriter(f,fieldnames=["ts","o","h","l","c","source"])
                writer.writeheader()
                writer.writerows(e.bars())
        else:
            result = e.status() if args.action == "status" else e.run_lab(time.time())
            print(json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False))
    finally:
        e.db.close()


if __name__ == "__main__":
    main()
