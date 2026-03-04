import os, time
from confluent_kafka import Producer
from common.generate_events import generate_transaction, generate_app_event

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
TOPIC_TX = os.getenv("TOPIC_TRANSACTIONS")
TOPIC_APP = os.getenv("TOPIC_APP_EVENTS")

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

def delivery_report(err, msg):
    if err:
        print("Delivery failed:", err)
    else:
        print(f"Produced to {msg.topic()} offset={msg.offset()}")

def main(rate_per_sec=5):
    while True:
        tx = generate_transaction()
        app = generate_app_event()
        producer.produce(TOPIC_TX, key=tx.user_id, value=tx.model_dump_json(), callback=delivery_report)
        producer.produce(TOPIC_APP, key=app.user_id, value=app.model_dump_json(), callback=delivery_report)
        producer.flush()
        time.sleep(1 / rate_per_sec)

if __name__ == "__main__":
    main()
