"""Replay the UCI Online Retail II dataset into Kafka as a stream of sales events.

Rows are sent in InvoiceDate order at a controlled rate. Raw rows are sent unchanged
(returns, zero prices, postage...): cleaning is Spark's job.
The data is read from the local file data/online_retail_ii.csv (nothing is downloaded).

Usage:
    .venv/bin/python producer/replay_dataset.py --rate 3000
    .venv/bin/python producer/replay_dataset.py --rate 500 --limit 50000
"""
import argparse  # Reads command-line options (--rate, --limit, ...).
import csv  # Reads the CSV file row by row.
import json  # Converts each event to JSON text.
import time  # Measures time and sleeps to control the sending rate.
from collections import defaultdict  # Dictionary that starts every new key at 0.
from pathlib import Path  # Builds file paths in a portable way.

from kafka import KafkaProducer  # Kafka client that publishes messages (kafka-python library).

# Default input file: <project>/data/online_retail_ii.csv (two folders up from this file).
DEFAULT_FILE = Path(__file__).resolve().parents[1] / "data" / "online_retail_ii.csv"

parser = argparse.ArgumentParser(description="Replay Online Retail II into Kafka.")  # Command-line parser.
parser.add_argument("--file", type=Path, default=DEFAULT_FILE)  # Which CSV to replay.
parser.add_argument("--rate", type=float, default=1000.0, help="events per second (default 1000)")  # Speed.
parser.add_argument("--limit", type=int, default=0, help="stop after N rows (default: whole file)")  # Max rows.
parser.add_argument("--topic", default="sales-events")  # Kafka topic to write to.
parser.add_argument("--bootstrap", default="localhost:9092")  # Kafka broker address.
args = parser.parse_args()  # Read the options given on the command line.

if not args.file.is_file():  # The CSV is not where we expect it...
    parser.error(f"dataset not found: {args.file}")  # ...stop with a clear message before connecting to Kafka.


def to_event(row, line_number):  # Converts one CSV row into the JSON event Spark expects.
    quantity = int(row["Quantity"])  # Units on the line (negative for returns).
    price = float(row["Price"])  # Unit price in GBP.
    return {  # The event; field names match SalesSchema.scala.
        "transaction_id": f"{row['Invoice']}-{line_number}",  # Unique, repeatable id: invoice + line number.
        "branch_id": row["Country"],  # Customer country plays the role of a branch.
        "terminal_id": "ONLINE",  # Sales channel (this retailer only sells online).
        "cashier_id": row["Customer ID"] or "GUEST",  # Customer number, or GUEST when missing.
        "product_id": row["StockCode"],  # Product code.
        "product_name": row["Description"],  # Product description.
        "quantity": quantity,  # Units.
        "unit_price": price,  # Price per unit.
        "total": round(quantity * price, 2),  # Line total, rounded to pennies.
        "timestamp": row["InvoiceDate"] + "+00:00",  # Original invoice time (event time), marked as UTC.
    }


producer = KafkaProducer(  # Connect to Kafka.
    bootstrap_servers=args.bootstrap,  # Broker address.
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),  # Event dict -> JSON bytes.
    key_serializer=lambda key: key.encode("utf-8"),  # Message key (country) -> bytes.
    linger_ms=20,  # Wait up to 20 ms to group messages into batches (faster sending).
)

print(f"Replaying {args.file.name} into '{args.topic}' at {args.rate:.0f} events/s...", flush=True)  # Start message.

lines_per_invoice = defaultdict(int)  # Counts lines seen per invoice, to number them 1, 2, 3...
sent = 0  # Events sent so far.
start = time.monotonic()  # Start time, used to pace the stream.
try:  # try/finally makes sure buffered messages are flushed on exit.
    with open(args.file, newline="", encoding="utf-8") as source:  # Open the CSV file as text.
        for row in csv.DictReader(source):  # Each row as a dict keyed by column name.
            if args.limit and sent >= args.limit:  # Stop early when --limit is reached.
                break  # Leave the loop.

            lines_per_invoice[row["Invoice"]] += 1  # This row is the next line of its invoice.
            event = to_event(row, lines_per_invoice[row["Invoice"]])  # Build the JSON event.
            producer.send(args.topic, key=event["branch_id"], value=event)  # Publish; same country -> same partition.
            sent += 1  # Count it.

            ahead = sent / args.rate - (time.monotonic() - start)  # Seconds we are ahead of the target rate.
            if ahead > 0:  # Sending too fast...
                time.sleep(ahead)  # ...so wait until we are back on schedule.

            if sent % 10000 == 0:  # Every 10,000 events...
                print(f"Sent {sent:,} events (event time {event['timestamp'][:16]})", flush=True)  # ...show progress.

except KeyboardInterrupt:  # Ctrl+C pressed.
    print("\nStopping replay...")  # Tell the user we are stopping.

finally:  # Always runs, even after Ctrl+C or an error.
    producer.flush()  # Send any messages still waiting in the buffer.
    producer.close()  # Close the Kafka connection.
    print(f"Sent {sent:,} events in {time.monotonic() - start:.0f}s.")  # Final summary.
