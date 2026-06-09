import argparse
import json
import os
import time
import uuid
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_EVENTS = os.getenv("POPULATION_TOPIC", "population-events")

DEMOGRAPHIC_RATES = {
    "India": {"BIRTH": 1.1, "DEATH": 2.5},
    "United States": {"BIRTH": 8.0, "DEATH": 9.5},
    "France": {"BIRTH": 45.0, "DEATH": 50.0},
    "Nigeria": {"BIRTH": 4.0, "DEATH": 12.0},
    "Brazil": {"BIRTH": 11.0, "DEATH": 18.0},
}

MODE_MULTIPLIER = {
    "slow": 2.5,
    "normal": 1.0,
    "burst": 0.4,
}


def ensure_topic() -> None:
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
        if TOPIC_EVENTS not in admin.list_topics():
            admin.create_topics([NewTopic(name=TOPIC_EVENTS, num_partitions=2, replication_factor=1)])
            print(f"Created topic: {TOPIC_EVENTS}")
    except Exception:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Population event simulator")
    parser.add_argument(
        "--mode", choices=["slow", "normal", "burst"], default="normal",
        help="Speed mode: slow=lower frequency, normal=default, burst=high frequency"
    )
    args = parser.parse_args()

    multiplier = MODE_MULTIPLIER[args.mode]
    ensure_topic()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(
        "Publishing simulated population events to "
        f"{TOPIC_EVENTS} on {KAFKA_BOOTSTRAP} (mode={args.mode})... Press Ctrl+C to stop."
    )

    last_emit = {
        country: {event_type: time.time() for event_type in rates}
        for country, rates in DEMOGRAPHIC_RATES.items()
    }

    while True:
        now = time.time()
        for country, rates in DEMOGRAPHIC_RATES.items():
            for event_type, interval in rates.items():
                if now - last_emit[country][event_type] >= interval * multiplier:
                    payload = {
                        "timestamp": int(now),
                        "event_id": str(uuid.uuid4()),
                        "country": country,
                        "event_type": event_type,
                    }
                    producer.send(TOPIC_EVENTS, value=payload)
                    print(f"Sent {event_type} for {country} @ {payload['timestamp']}")
                    last_emit[country][event_type] = now
        time.sleep(0.1)


if __name__ == "__main__":
    main()
