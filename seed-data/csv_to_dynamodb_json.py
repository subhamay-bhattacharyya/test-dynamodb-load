#!/usr/bin/env python3
"""Load a term,definition CSV into a DynamoDB table with BatchWriteItem.

Usage:
    python3 csv_to_dynamo_json.py input.csv TABLE_NAME [--region REGION]
                                  [--endpoint-url URL] [--json OUTPUT.json]

Each CSV row becomes a PutRequest in the same shape as the JSON sample:
    {"PutRequest": {"Item": {"term": {"S": ...}, "definition": {"S": ...}}}}

Items are written in batches of 25 (the BatchWriteItem limit). Any items
DynamoDB returns as UnprocessedItems are retried with exponential backoff.

Credentials come from the standard boto3 chain (env vars, ~/.aws, IAM role).
"""

import argparse
import csv
import json
import sys
import time

import boto3
from botocore.exceptions import BotoCoreError, ClientError

BATCH_SIZE = 25  # BatchWriteItem accepts at most 25 put/delete requests
MAX_RETRIES = 8  # attempts for unprocessed items per batch
BASE_BACKOFF_SECONDS = 0.1


def read_items(csv_path):
    """Read the CSV and return a list of PutRequest dicts."""
    items = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = {"term", "definition"} - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"CSV is missing column(s): {', '.join(sorted(missing))}")
        for line_no, row in enumerate(reader, start=2):
            term = (row["term"] or "").strip()
            definition = (row["definition"] or "").strip()
            if not term:
                raise ValueError(f"Line {line_no}: empty term")
            items.append(
                {
                    "PutRequest": {
                        "Item": {
                            "term": {"S": term},
                            "definition": {"S": definition},
                        }
                    }
                }
            )
    return items


def chunked(seq, size):
    for i in range(0, len(seq), size):
        yield seq[i : i + size]


def batch_write_all(client, table_name, requests):
    """Write every request to the table, retrying unprocessed items."""
    written = 0
    for batch in chunked(requests, BATCH_SIZE):
        pending = {table_name: batch}
        attempt = 0
        while pending:
            response = client.batch_write_item(RequestItems=pending)
            unprocessed = response.get("UnprocessedItems", {})
            written += sum(len(v) for v in pending.values()) - sum(
                len(v) for v in unprocessed.values()
            )
            if not unprocessed:
                break
            attempt += 1
            if attempt > MAX_RETRIES:
                raise RuntimeError(
                    f"{sum(len(v) for v in unprocessed.values())} item(s) still "
                    f"unprocessed after {MAX_RETRIES} retries"
                )
            time.sleep(BASE_BACKOFF_SECONDS * (2**attempt))
            pending = unprocessed
    return written


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("csv_path", help="CSV file with term and definition columns")
    parser.add_argument("table_name", help="Target DynamoDB table name")
    parser.add_argument("--region", help="AWS region (defaults to the boto3 config)")
    parser.add_argument(
        "--endpoint-url", help="Custom endpoint, e.g. http://localhost:8000"
    )
    parser.add_argument(
        "--json",
        dest="json_path",
        help="Also save the PutRequest array to this JSON file",
    )
    args = parser.parse_args()

    try:
        requests = read_items(args.csv_path)
    except (OSError, ValueError) as exc:
        print(f"Error reading CSV: {exc}", file=sys.stderr)
        return 1

    if args.json_path:
        with open(args.json_path, "w", encoding="utf-8") as f:
            json.dump(requests, f, indent=2, ensure_ascii=False)
            f.write("\n")
        print(f"Saved {len(requests)} items to {args.json_path}")

    client = boto3.client(
        "dynamodb", region_name=args.region, endpoint_url=args.endpoint_url
    )
    try:
        written = batch_write_all(client, args.table_name, requests)
    except (BotoCoreError, ClientError, RuntimeError) as exc:
        print(f"Error writing to DynamoDB: {exc}", file=sys.stderr)
        return 1

    print(f"Wrote {written} item(s) to table '{args.table_name}'")
    return 0


if __name__ == "__main__":
    sys.exit(main())
