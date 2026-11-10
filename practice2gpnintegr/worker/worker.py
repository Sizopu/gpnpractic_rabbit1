import json, os, time, pika
HOST=os.getenv("RABBITMQ_HOST","localhost"); USER=os.getenv("RABBITMQ_USER","repair_admin")
PASSWORD=os.getenv("RABBITMQ_PASSWORD","RepairLab_26!Qx7")
KIND=os.environ["WORK_TYPE"]; QUEUE=os.environ["QUEUE_NAME"]
PRICE=float(os.environ["PRICE_PER_UNIT"]); DAYS=int(os.environ["DAYS"])

def connect():
    p=pika.ConnectionParameters(HOST,credentials=pika.PlainCredentials(USER,PASSWORD),heartbeat=30)
    while True:
        try: return pika.BlockingConnection(p)
        except pika.exceptions.AMQPConnectionError:
            print("[WORKER] Жду RabbitMQ",flush=True); time.sleep(3)

def main():
    conn=connect(); ch=conn.channel(); ch.exchange_declare("repair.dlx","direct",durable=True)
    dead=QUEUE+"_dlq"
    ch.queue_declare(QUEUE,durable=True,arguments={"x-dead-letter-exchange":"repair.dlx","x-dead-letter-routing-key":dead})
    ch.queue_declare(dead, durable=True)
    ch.queue_bind(
        queue=dead,
        exchange="repair.dlx",
        routing_key=dead
    )
    def callback(channel,method,props,body):
        try:
            task=json.loads(body); quantity=float(task["work"]["quantity"])
            if task["work"]["type"]!=KIND or quantity<=0: raise ValueError("Неверная задача")
            answer={"request_id":task["request_id"],"well_number":task["well_number"],
                "work_type":KIND,"quantity":quantity,"cost":round(quantity*PRICE,2),
                "days":DAYS,"executor":KIND+"_service"}
            channel.basic_publish(exchange="",routing_key="calculation_results",
                body=json.dumps(answer,ensure_ascii=False).encode(),
                properties=pika.BasicProperties(delivery_mode=2,content_type="application/json",
                    correlation_id=props.correlation_id),mandatory=True)
            print(f"[{KIND.upper()}] {task['request_id']}: {answer['cost']} RUB, {DAYS} дней",flush=True)
            channel.basic_ack(method.delivery_tag)
        except Exception as e:
            print(f"[{KIND.upper()}] Ошибка: {e}",flush=True); channel.basic_nack(method.delivery_tag,requeue=False)
    ch.basic_consume(QUEUE,on_message_callback=callback)
    print(f"[{KIND.upper()}] Слушаю {QUEUE}",flush=True); ch.start_consuming()

if __name__=="__main__": main()
