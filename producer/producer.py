"""
UPI Transaction Simulator — Kafka Producer
Generates ~1000 realistic UPI transactions per second with ~2% fraud injection.
"""

import json
import random
import string
import time
from datetime import datetime, timezone

from faker import Faker
from confluent_kafka import Producer, KafkaException

fake = Faker("en_IN")

KAFKA_BOOTSTRAP = "kafka:29092"
KAFKA_TOPIC     = "upi_transactions"
BATCH_SIZE      = 100
BURST_INTERVAL  = 0.1

MERCHANT_CATEGORIES = [
    "food_delivery", "grocery", "electronics", "fashion",
    "recharge", "utility_bill", "travel", "pharmacy",
    "fuel", "education", "entertainment", "peer_to_peer",
]

CITIES = [
    "Hyderabad", "Bangalore", "Mumbai", "Delhi", "Chennai",
    "Pune", "Kolkata", "Jaipur", "Ahmedabad", "Lucknow",
    "Kochi", "Indore", "Chandigarh", "Coimbatore", "Vizag",
]

UPI_BANKS = ["okicici", "oksbi", "okhdfc", "okaxi", "ybl", "paytm", "ibl", "kotak", "upi"]

SENDERS   = []
RECEIVERS = []


def _make_upi_id(name, bank):
    clean = name.lower().replace(" ", ".").replace("'", "")
    return f"{clean}@{bank}"


def _init_pools():
    global SENDERS, RECEIVERS
    for _ in range(50):
        name = fake.name()
        bank = random.choice(UPI_BANKS)
        SENDERS.append({
            "name": name,
            "upi": _make_upi_id(name, bank),
            "device_id": f"DVC_{''.join(random.choices(string.ascii_uppercase + string.digits, k=8))}",
        })
    for _ in range(30):
        merchant = random.choice([
            "swiggy", "zomato", "bigbasket", "flipkart", "amazon",
            "paytm.merchant", "phonepe.merchant", "jio.mart",
            "uber", "ola", "irctc", "bookmyshow", "airtel",
            "reliance.digital", "croma", "apollo.pharmacy",
            "petrol.bunk", "byjus", "hotstar", "netflix",
            "dmart", "zepto", "blinkit", "myntra", "nykaa",
        ])
        RECEIVERS.append(f"{merchant}@{random.choice(UPI_BANKS)}")


def generate_transaction():
    """Generate a single UPI transaction event.
    NOTE: For fraud transactions, hour_of_day is intentionally overridden to
    1-5 (unusual hour) even though event_ts reflects the real current time.
    This drives the is_unusual_hour fraud-scoring rule in bronze_to_silver.py.
    txn_hour (derived from event_ts) will differ for these records by design.
    """
    now      = datetime.now(timezone.utc)
    sender   = random.choice(SENDERS)
    is_fraud = random.random() < 0.02

    if is_fraud:
        amount        = round(random.uniform(20000, 99999), 2)
        is_new_device = True
        hour          = random.randint(1, 5)
    else:
        amount        = round(random.uniform(10, 5000), 2)
        is_new_device = random.random() < 0.05
        hour          = now.hour

    txn_id = f"UPI{now.strftime('%Y%m%d%H%M%S')}{''.join(random.choices(string.ascii_uppercase + string.digits, k=8))}"
    device = (
        f"DVC_{''.join(random.choices(string.ascii_uppercase + string.digits, k=8))}"
        if is_new_device else sender["device_id"]
    )

    return {
        "txn_id": txn_id,
        "sender_upi": sender["upi"],
        "receiver_upi": random.choice(RECEIVERS),
        "sender_name": sender["name"],
        "amount": amount,
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "city": random.choice(CITIES),
        "device_id": device,
        "timestamp": now.isoformat(),
        "is_new_device": is_new_device,
        "hour_of_day": hour,
    }


def _on_delivery(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")


def main():
    _init_pools()

    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "socket.timeout.ms": 15000,
        "message.timeout.ms": 15000,
        "retries": 5,
        "retry.backoff.ms": 1000,
    }

    producer = None
    while True:
        try:
            producer = Producer(conf)
            producer.list_topics(timeout=10)
            print(f"✅ Connected to Kafka at {KAFKA_BOOTSTRAP}")
            break
        except KafkaException as e:
            print(f"⏳ Waiting for Kafka... ({e})")
            time.sleep(5)

    sent_count = 0
    print(f"🚀 Starting UPI transaction simulation → topic: {KAFKA_TOPIC}")

    while True:
        try:
            for _ in range(BATCH_SIZE):
                event = generate_transaction()
                producer.produce(KAFKA_TOPIC, value=json.dumps(event).encode("utf-8"), on_delivery=_on_delivery)
                sent_count += 1

            producer.poll(0)
            producer.flush()

            if sent_count % 5000 == 0:
                print(f"📤 Sent {sent_count} transactions")

            time.sleep(BURST_INTERVAL)

        except Exception as e:
            print(f"❌ Producer error: {e}")
            time.sleep(5)


if __name__ == "__main__":
    main()
