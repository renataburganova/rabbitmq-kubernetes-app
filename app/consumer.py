import json
import os
import time

import pika

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/%2F")
EXCHANGE = "calculations"
DLX = "calculations.dlx"
QUEUE = "calculations.queue"
DLQ = "calculations.dlq"

def calculate(data):
    operation = data["operation"]
    a = float(data["a"])
    b = float(data["b"])
    if operation == "add":
        return a + b
    if operation == "subtract":
        return a - b
    if operation == "multiply":
        return a * b
    if operation == "divide":
        return a / b
    raise ValueError(f"Unsupported operation: {operation}")

def connect():
    params = pika.URLParameters(RABBITMQ_URL)
    params.heartbeat = 30
    params.blocked_connection_timeout = 30
    return pika.BlockingConnection(params)

def main():
    while True:
        connection = None
        try:
            connection = connect()
            channel = connection.channel()
            channel.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            channel.exchange_declare(exchange=DLX, exchange_type="topic", durable=True)
            channel.queue_declare(
                queue=QUEUE,
                durable=True,
                arguments={"x-dead-letter-exchange": DLX, "x-dead-letter-routing-key": "failed"},
            )
            channel.queue_bind(exchange=EXCHANGE, queue=QUEUE, routing_key="calc.*")
            channel.queue_declare(queue=DLQ, durable=True)
            channel.queue_bind(exchange=DLX, queue=DLQ, routing_key="failed")
            channel.basic_qos(prefetch_count=1)
            print(f"Consumer ready; consuming from {QUEUE}; failed messages go to {DLQ}", flush=True)

            def on_message(ch, method, properties, body):
                try:
                    data = json.loads(body)
                    result = calculate(data)
                    print(
                        f"SUCCESS id={data.get('id')} operation={data['operation']} "
                        f"inputs=({data['a']}, {data['b']}) result={result}",
                        flush=True,
                    )
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                except Exception as exc:
                    print(f"FAILED reason={exc}; rejecting to DLQ body={body!r}", flush=True)
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

            channel.basic_consume(queue=QUEUE, on_message_callback=on_message)
            channel.start_consuming()
        except Exception as exc:
            print(f"Consumer connection error: {exc}; retrying in 5s", flush=True)
            try:
                if connection and connection.is_open:
                    connection.close()
            except Exception:
                pass
            time.sleep(5)

if __name__ == "__main__":
    main()
