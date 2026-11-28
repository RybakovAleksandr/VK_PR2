import argparse
import json
import os
import signal

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer


TOPIC = "temperature"
BROKER = os.environ["KAFKA_BROKER"]

# Фиксированные идентификаторы: перезапуск генератора повторяет те же замеры.
INITIAL = [
    ("evt-01", "2026-05-15T20:00:00Z", 20),
    ("evt-02", "2026-05-15T22:00:00Z", 22),
    ("evt-02", "2026-05-15T22:00:00Z", 22),
    ("evt-04", "2026-05-16T00:03:00Z", 19),
]
LATE = [("evt-03", "2026-05-15T23:59:00Z", 24)]


def send(events):
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                         "delivery.timeout.ms": 30000})
    errors = []

    def delivered(error, message):
        if error:
            errors.append(str(error))
        else:
            print(f"Kafka: {message.topic()}[{message.partition()}] offset={message.offset()}")

    for event_id, stamp, value in events:
        event = dict(event_id=event_id, sensor_id="room-01", event_time=stamp, temperature_c=value)
        producer.produce(TOPIC, key=event["sensor_id"], value=json.dumps(event), on_delivery=delivered)
    producer.flush()
    if errors:
        raise RuntimeError("; ".join(errors))


def store(db, event):
    with db.transaction():
        inserted = db.execute("""
            INSERT INTO measurements (event_id, sensor_id, event_time, temperature_c)
            VALUES (%(event_id)s, %(sensor_id)s, %(event_time)s, %(temperature_c)s)
            ON CONFLICT (event_id) DO NOTHING RETURNING event_id
        """, event).fetchone()
        if inserted:
            db.execute("""
                INSERT INTO latest_readings (event_id, sensor_id, event_time, temperature_c)
                VALUES (%(event_id)s, %(sensor_id)s, %(event_time)s, %(temperature_c)s)
                ON CONFLICT (sensor_id) DO UPDATE SET
                    event_id = EXCLUDED.event_id, event_time = EXCLUDED.event_time,
                    temperature_c = EXCLUDED.temperature_c
                WHERE (EXCLUDED.event_time, EXCLUDED.event_id) >
                      (latest_readings.event_time, latest_readings.event_id)
            """, event)
    return bool(inserted)


def consume():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": "temperature-monitor",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False,
                         "allow.auto.create.topics": False})
    consumer.subscribe([TOPIC])
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
            while running:
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                event = json.loads(msg.value())
                inserted = store(db, event)
                consumer.commit(message=msg, asynchronous=False)
                print(f"offset={msg.offset()} {event['event_id']}: {'saved' if inserted else 'duplicate'}")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("consume")
    commands.add_parser("send").add_argument("phase", choices=["initial", "late"])
    args = parser.parse_args()
    if args.command == "consume":
        consume()
    else:
        send(INITIAL if args.phase == "initial" else LATE)
