
import json
import os
import time

import pika


EXCHANGE = "market_price_events"
DLX = "market_price_dlx"
INVALID_QUEUE = "market_price_invalid"

DEPARTMENT_NAME = os.getenv(
    "DEPARTMENT_NAME",
    "Подразделение",
)
QUEUE_NAME = os.getenv(
    "QUEUE_NAME",
    "market_department",
)


def connect():
    username = os.getenv("RABBITMQ_USER", "market_admin")
    password = os.getenv("RABBITMQ_PASS", "MarketLab_26!Rx9")

    credentials = pika.PlainCredentials(username, password)

    while True:
        try:
            params = pika.ConnectionParameters(
                host="rabbitmq",
                port=5672,
                credentials=credentials,
                heartbeat=60,
                connection_attempts=3,
                retry_delay=2,
            )
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print(f"[{DEPARTMENT_NAME}] Ожидание RabbitMQ...")
            time.sleep(3)


def main():
    connection = connect()
    channel = connection.channel()

    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type="fanout",
        durable=True,
    )

    channel.exchange_declare(
        exchange=DLX,
        exchange_type="direct",
        durable=True,
    )

    channel.queue_declare(
        queue=INVALID_QUEUE,
        durable=True,
    )

    channel.queue_bind(
        exchange=DLX,
        queue=INVALID_QUEUE,
        routing_key="invalid",
    )

    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": "invalid",
        },
    )

    channel.queue_bind(
        exchange=EXCHANGE,
        queue=QUEUE_NAME,
    )

    channel.basic_qos(prefetch_count=1)

    def process_message(ch, method, properties, body):
        try:
            event = json.loads(body.decode("utf-8"))

            if not isinstance(event, dict):
                raise ValueError("Событие должно быть JSON-объектом")

            required = {
                "event_id",
                "event_type",
                "barrel_price",
                "currency",
                "published_at",
            }

            if not required.issubset(event):
                raise ValueError("Не хватает обязательных полей")

            price = float(event["barrel_price"])

            if price <= 0:
                raise ValueError("Цена должна быть больше нуля")

            print(
                f"[{DEPARTMENT_NAME}] Получено событие "
                f"{event['event_id']}: "
                f"{price:.2f} {event['currency']}/баррель"
            )

            ch.basic_ack(
                delivery_tag=method.delivery_tag,
            )

        except (
            json.JSONDecodeError,
            ValueError,
            TypeError,
            KeyError,
        ) as exc:
            print(
                f"[{DEPARTMENT_NAME}] "
                f"Некорректное сообщение: {exc}"
            )

            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )

    channel.basic_consume(
        queue=QUEUE_NAME,
        on_message_callback=process_message,
    )

    print(
        f"[{DEPARTMENT_NAME}] Подписан на события изменения цены."
    )

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
