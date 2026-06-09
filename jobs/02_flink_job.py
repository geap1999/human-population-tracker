import os
import json
from datetime import datetime, timedelta, timezone
from io import BytesIO
from minio import Minio

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common import SimpleStringSchema, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.common.time import Time
from pyflink.datastream.functions import FlatMapFunction

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "population-lake")
POPULATION_TOPIC = os.getenv("POPULATION_TOPIC", "population-events")


def _ensure_bucket():
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)


class PopulationEventParser(FlatMapFunction):
    def flat_map(self, value):
        try:
            event = json.loads(value)
            country = event.get("country")
            event_type = event.get("event_type")
            if country and event_type in {"BIRTH", "DEATH"}:
                yield (country, event_type, 1)
        except Exception:
            return


def sink_population_window(data):
    country, event_type, event_count = data
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    window_end = datetime.now(timezone.utc)
    window_start = window_end - timedelta(seconds=30)
    payload = {
        "country": country,
        "event_type": event_type,
        "event_count": int(event_count),
        "window_start": window_start.isoformat(),
        "window_end": window_end.isoformat(),
    }
    filename = f"raw/stream_counts/{country}_{event_type}_{window_end.strftime('%Y%m%d%H%M%S%f')}.json"
    data_bytes = json.dumps(payload).encode("utf-8")
    client.put_object(MINIO_BUCKET, filename, BytesIO(data_bytes), len(data_bytes))
    print(f"WINDOW COUNT: {country} {event_type} -> {event_count}")
    return data


def main():
    _ensure_bucket()
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = KafkaSource.builder() \
        .set_bootstrap_servers(KAFKA_BOOTSTRAP) \
        .set_topics(POPULATION_TOPIC) \
        .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "Kafka Population Source")

    aggregated = stream.flat_map(
        PopulationEventParser(),
        output_type=Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT()]),
    ).key_by(lambda x: (x[0], x[1])) \
        .window(TumblingProcessingTimeWindows.of(Time.seconds(30))) \
        .reduce(lambda a, b: (a[0], a[1], a[2] + b[2]))

    aggregated.map(
        sink_population_window,
        output_type=Types.TUPLE([Types.STRING(), Types.STRING(), Types.INT()]),
    )

    env.execute("Population_Streaming")


if __name__ == "__main__":
    main()
