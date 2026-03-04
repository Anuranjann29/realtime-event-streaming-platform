import os, json
from confluent_kafka import Consumer, Producer, KafkaError
import psycopg2
from src.common.models import TransactionEvent, AppEvent

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_TX = os.getenv("TOPIC_TRANSACTIONS")
TOPIC_APP = os.getenv("TOPIC_APP_EVENTS")
DLQ_TX = os.getenv("DLQ_TRANSACTIONS")
DLQ_APP = os.getenv("DLQ_APP_EVENTS")

PG = dict(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)

dlq_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "raw-ingest-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe([TOPIC_TX, TOPIC_APP])

def send_to_dlq(topic, key, payload, error_msg):
    dlq_producer.produce(topic, key=key, value=json.dumps({"error": error_msg, "payload": payload}))
    dlq_producer.flush()

def main():
    conn = psycopg2.connect(**PG)
    cur = conn.cursor()
    print("Consumer running...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print("Kafka error:", msg.error())
                continue

            topic = msg.topic()
            key = (msg.key() or b"").decode("utf-8")
            raw = msg.value().decode("utf-8")

            try:
                data = json.loads(raw)

                if topic == TOPIC_TX:
                    ev = TransactionEvent(**data)
                    cur.execute("""
                        INSERT INTO transactions_raw(event_id,user_id,amount,currency,status,merchant,event_time)
                        VALUES (%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (event_id) DO NOTHING
                    """, (ev.event_id, ev.user_id, ev.amount, ev.currency, ev.status, ev.merchant, ev.event_time))
                else:
                    ev = AppEvent(**data)
                    cur.execute("""
                        INSERT INTO app_events_raw(event_id,user_id,event_type,device,ip,event_time)
                        VALUES (%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (event_id) DO NOTHING
                    """, (ev.event_id, ev.user_id, ev.event_type, ev.device, ev.ip, ev.event_time))

                conn.commit()
                consumer.commit(message=msg)

            except Exception as e:
                send_to_dlq(DLQ_TX if topic == TOPIC_TX else DLQ_APP, key, raw, str(e))
                print("Sent to DLQ:", e)

    finally:
        consumer.close()
        cur.close()
        conn.close()

if __name__ == "__main__":
    main()
import os, json
from confluent_kafka import Consumer, Producer, KafkaError
import psycopg2
from src.common.models import TransactionEvent, AppEvent

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_TX = os.getenv("TOPIC_TRANSACTIONS")
TOPIC_APP = os.getenv("TOPIC_APP_EVENTS")
DLQ_TX = os.getenv("DLQ_TRANSACTIONS")
DLQ_APP = os.getenv("DLQ_APP_EVENTS")

PG = dict(
    host=os.getenv("POSTGRES_HOST"),
    port=os.getenv("POSTGRES_PORT"),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)

dlq_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "raw-ingest-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe([TOPIC_TX, TOPIC_APP])

def send_to_dlq(topic, key, payload, error_msg):
    dlq_producer.produce(topic, key=key, value=json.dumps({"error": error_msg, "payload": payload}))
    dlq_producer.flush()

def main():
    conn = psycopg2.connect(**PG)
    cur = conn.cursor()
    print("Consumer running...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print("Kafka error:", msg.error())
                continue

            topic = msg.topic()
            key = (msg.key() or b"").decode("utf-8")
            raw = msg.value().decode("utf-8")

            try:
                data = json.loads(raw)

                if topic == TOPIC_TX:
                    ev = TransactionEvent(**data)
                    cur.execute("""
                        INSERT INTO transactions_raw(event_id,user_id,amount,currency,status,merchant,event_time)
                        VALUES (%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (event_id) DO NOTHING
                    """, (ev.event_id, ev.user_id, ev.amount, ev.currency, ev.status, ev.merchant, ev.event_time))
                else:
                    ev = AppEvent(**data)
                    cur.execute("""
                        INSERT INTO app_events_raw(event_id,user_id,event_type,device,ip,event_time)
                        VALUES (%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (event_id) DO NOTHING
                    """, (ev.event_id, ev.user_id, ev.event_type, ev.device, ev.ip, ev.event_time))

                conn.commit()
                consumer.commit(message=msg)

            except Exception as e:
                send_to_dlq(DLQ_TX if topic == TOPIC_TX else DLQ_APP, key, raw, str(e))
                print("Sent to DLQ:", e)

    finally:
        consumer.close()
        cur.close()
        conn.close()

if __name__ == "__main__":
    main()
