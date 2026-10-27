
import json
import os
import time

import pika


BRIGADE_NAME = os.getenv("BRIGADE_NAME", "Ремонтная бригада")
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
            print(f"[{BRIGADE_NAME}] Ожидание RabbitMQ...")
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

    channel.basic_qos(prefetch_count=1)

    def process_message(ch, method, properties, body):
        try:
            request = json.loads(body.decode("utf-8"))

            required = {
                "request_id",
                "well_id",
                "operation",
                "priority",
            }

            if not isinstance(request, dict):
                raise ValueError("Сообщение должно быть JSON-объектом")

            if not required.issubset(request):
                raise ValueError("Отсутствуют обязательные поля")

            if (
                not isinstance(request["well_id"], int)
                or request["well_id"] <= 0
            ):
                raise ValueError("Некорректный номер скважины")

            print(
                f"[{BRIGADE_NAME}] Принята заявка "
                f"{request['request_id']}: "
                f"скважина №{request['well_id']}; "
                f"работа: {request['operation']}; "
                f"приоритет: {request['priority']}"
            )

            # Имитация выполнения работы.
            time.sleep(2)

            ch.basic_ack(delivery_tag=method.delivery_tag)

            print(
                f"[{BRIGADE_NAME}] Заявка "
                f"{request['request_id']} обработана."
            )

        except (
            json.JSONDecodeError,
            ValueError,
            TypeError,
            KeyError,
        ) as exc:
            print(f"[{BRIGADE_NAME}] Ошибка сообщения: {exc}")

            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )

    channel.basic_consume(
        queue=QUEUE,
        on_message_callback=process_message,
    )

    print(f"[{BRIGADE_NAME}] Ожидает заявки...")

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
