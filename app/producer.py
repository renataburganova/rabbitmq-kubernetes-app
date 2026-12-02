import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
INTERVAL = float(os.getenv("PRODUCER_INTERVAL", "5"))
EXCHANGE = "calculations"

def connect():
    params = pika.URLParameters(RABBITMQ_URL)
    params.heartbeat = 30
    params.blocked_connection_timeout = 30
    return pika.BlockingConnection(params)

def main():
    operations = [
        ("add", lambda: (random.randint(1, 100), random.randint(1, 100))),
        ("subtract", lambda: (random.randint(1, 100), random.randint(1, 100))),
        ("multiply", lambda: (random.randint(1, 20), random.randint(1, 20))),
        ("divide", lambda: (random.randint(1, 100), random.choice([0, 1, 2, 3, 4, 5, 10]))),
    ]
    while True:
        try:
            connection = connect()
            channel = connection.channel()
            channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            channel.confirm_delivery()
            print("Producer connected; publishing every", INTERVAL, "seconds", flush=True)
            while True:
                operation, operands = random.choice(operations)
                a, b = operands()
                message = {
                    "id": str(uuid.uuid4()),
                    "operation": operation,
                    "a": a,
                    "b": b,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                routing_key = f"calc.{operation}"
                channel.basic_publish(
                    exchange=EXCHANGE,
                    routing_key=routing_key,
                    body=json.dumps(message),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        message_id=message["id"],
                    ),
                    mandatory=True,
                )
                print(f"Published {routing_key}: {message}", flush=True)
                time.sleep(INTERVAL)
        except Exception as exc:
            print(f"Producer connection/publish error: {exc}; retrying in 5s", flush=True)
            try:
                connection.close()
            except Exception:
                pass
            time.sleep(5)

if __name__ == "__main__":
    main()
