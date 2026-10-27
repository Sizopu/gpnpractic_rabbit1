
import json
import os
import time
import uuid

import pika


QUEUE = "well_repair_requests"
DLX = "well_repair_dlx"
INVALID_QUEUE = "well_repair_invalid"


def connect():
    username = os.getenv("RABBITMQ_USER", "dispatch_admin")
    password = os.getenv("RABBITMQ_PASS", "DispatchLab_26!Qx7")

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
            print("[Диспетчер] RabbitMQ недоступен, повтор подключения...")
            time.sleep(3)


def main():
    connection = connect()
    channel = connection.channel()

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
        queue=QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": "invalid",
        },
    )

    channel.confirm_delivery()

    requests = [
        {
            "well_id": 114,
            "operation": "Проверка насосного оборудования",
            "priority": "normal",
        },
        {
            "well_id": 228,
            "operation": "Замена фильтра",
            "priority": "high",
        },
        {
            "well_id": 319,
            "operation": "Диагностика давления",
            "priority": "critical",
        },
        {
            "well_id": 427,
            "operation": "Плановое техническое обслуживание",
            "priority": "normal",
        },
        {
            "well_id": 536,
            "operation": "Проверка запорной арматуры",
            "priority": "high",
        },
        {
            "well_id": 641,
            "operation": "Осмотр трубопровода",
            "priority": "normal",
        },
    ]

    try:
        for item in requests:
            message = {
                "request_id": str(uuid.uuid4()),
                **item,
            }

            published = channel.basic_publish(
                exchange="",
                routing_key=QUEUE,
                body=json.dumps(
                    message,
                    ensure_ascii=False,
                ).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                    type="WellRepairRequest",
                    message_id=message["request_id"],
                ),
                mandatory=True,
            )

            if published:
                print(
                    f"[Диспетчер] Заявка {message['request_id']} "
                    f"на скважину №{message['well_id']} отправлена."
                )
            else:
                print("[Диспетчер] Брокер не подтвердил публикацию.")

    finally:
        connection.close()


if __name__ == "__main__":
    main()
