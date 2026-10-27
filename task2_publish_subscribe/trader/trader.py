
import json
import os
import time
import uuid
from datetime import datetime, timezone

import pika


EXCHANGE = "market_price_events"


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
            print("[Трейдинг] Ожидание RabbitMQ...")
            time.sleep(3)


def main():
    connection = connect()
    channel = connection.channel()

    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type="fanout",
        durable=True,
    )

    channel.confirm_delivery()

    prices = [76.35, 78.20, 77.64]

    try:
        for price in prices:
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "OilBarrelPriceChanged",
                "barrel_price": price,
                "currency": "USD",
                "published_at": datetime.now(
                    timezone.utc
                ).isoformat(),
            }

            published = channel.basic_publish(
                exchange=EXCHANGE,
                routing_key="",
                body=json.dumps(
                    event,
                    ensure_ascii=False,
                ).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                    type="OilBarrelPriceChanged",
                    message_id=event["event_id"],
                ),
                mandatory=True,
            )

            if published:
                print(
                    f"[Трейдинг] Опубликовано изменение цены: "
                    f"{price:.2f} USD за баррель"
                )
            else:
                print("[Трейдинг] Публикация не подтверждена.")

    finally:
        connection.close()


if __name__ == "__main__":
    main()
