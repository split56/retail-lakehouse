import json
import sys
from pathlib import Path
from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[1]

batch_id = sys.argv[1]

producer = Producer({
    'bootstrap.servers': 'localhost:9092',
    'enable.idempotence': True,
    'acks': 'all'
})

errors = []

def report(err, msg):
    if err:
        errors.append(str(err))

sources = {
    "orders": "lakehouse.orders.v1",
    "refunds": "lakehouse.refunds.v1",
}

for dataset, topic in sources.items():
    path = (
        ROOT / "data" / "landing" / batch_id / f"{dataset}.json"
    )

    if not path.exists():
        continue

    with open(path, encoding="utf-8") as file:
        for line in file:
            event = json.loads(line)

            producer.produce(
                topic=topic,
                key=str(event["order_id"]),
                value=json.dumps(event),
                on_delivery=report
            )

            producer.poll(0)

    remaining = producer.flush(30)

    if remaining or errors:
        raise RuntimeError(
            f"Delivery failure: {errors}"
        )

print(f"Published {batch_id}")