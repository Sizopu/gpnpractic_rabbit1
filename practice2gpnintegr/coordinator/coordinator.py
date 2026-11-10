import json, os, threading, time, uuid
import pika

HOST=os.getenv("RABBITMQ_HOST","localhost")
USER=os.getenv("RABBITMQ_USER","repair_admin")
PASSWORD=os.getenv("RABBITMQ_PASSWORD","RepairLab_26!Qx7")
WORK_TYPES={"drilling","electrical","logistics"}
pending={}
lock=threading.Lock()

def connect():
    params=pika.ConnectionParameters(HOST, credentials=pika.PlainCredentials(USER,PASSWORD), heartbeat=30)
    while True:
        try: return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print("[COORDINATOR] RabbitMQ ещё не готов; повтор через 3 секунды",flush=True); time.sleep(3)

def topology(ch):
    ch.exchange_declare(
        exchange="repair.dlx",
        exchange_type="direct",
        durable=True
    )

    ch.exchange_declare(
        exchange="repair.work",
        exchange_type="direct",
        durable=True
    )

    ch.queue_declare(
        queue="repair_requests_dlq",
        durable=True
    )

    ch.queue_bind(
        queue="repair_requests_dlq",
        exchange="repair.dlx",
        routing_key="repair_requests_dlq"
    )

    ch.queue_declare(
        queue="calculation_results",
        durable=True
    )

    for kind in ["drilling", "electrical", "logistics"]:
        queue_name = kind + "_requests"
        dead_queue = queue_name + "_dlq"

        ch.queue_declare(
            queue=dead_queue,
            durable=True
        )

        ch.queue_bind(
            queue=dead_queue,
            exchange="repair.dlx",
            routing_key=dead_queue
        )

        ch.queue_declare(
            queue=queue_name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "repair.dlx",
                "x-dead-letter-routing-key": dead_queue
            }
        )

        ch.queue_bind(
            queue=queue_name,
            exchange="repair.work",
            routing_key=kind
        )

    ch.queue_declare(
        queue="repair_requests",
        durable=True,
        arguments={
            "x-dead-letter-exchange": "repair.dlx",
            "x-dead-letter-routing-key": "repair_requests_dlq"
        }
    )

def publish(ch, exchange, key, payload, corr, expiration=None):
    ch.basic_publish(exchange=exchange,routing_key=key,
        body=json.dumps(payload,ensure_ascii=False).encode(),
        properties=pika.BasicProperties(delivery_mode=2,content_type="application/json",
            correlation_id=corr,expiration=str(expiration) if expiration else None),mandatory=True)

def on_request(ch, method, props, body):
    try:
        req=json.loads(body); works=req["works"]
        tasks={x["type"]:x for x in works}
        if set(tasks)!=WORK_TYPES or len(tasks)!=len(works): raise ValueError("Нужны ровно три уникальных вида работ")
        for task in tasks.values():
            if float(task["quantity"])<=0: raise ValueError("Количество должно быть больше нуля")
        corr=str(uuid.uuid4())
        with lock:
            pending[corr]={"request_id":req["request_id"],"well_number":req["well_number"],
                           "expected":set(tasks),"results":{}}
        print(f"[SPLITTER] {req['request_id']}: заявка разделена на 3 части",flush=True)
        for kind, task in tasks.items():
            publish(ch,"repair.work",kind,{"request_id":req["request_id"],
                "well_number":req["well_number"],"work":task},corr,600000)
            print(f"[MESSAGE ROUTER] {kind} -> {kind}_requests",flush=True)
        ch.basic_ack(method.delivery_tag)
    except Exception as e:
        print(f"[INVALID MESSAGE] {e}",flush=True); ch.basic_nack(method.delivery_tag,requeue=False)

def on_result(ch, method, props, body):
    try:
        if not props.correlation_id: raise ValueError("Нет correlation_id")
        result=json.loads(body); kind=result["work_type"]
        with lock:
            state=pending.get(props.correlation_id)
            if state is None:
                print("[AGGREGATOR] Ответ с неизвестным correlation_id",flush=True)
                ch.basic_ack(method.delivery_tag); return
            if kind not in state["expected"]: raise ValueError("Неожиданный тип ответа")
            state["results"][kind]=result
            print(f"[AGGREGATOR] {state['request_id']}: получен {kind} ({len(state['results'])}/3)",flush=True)
            if len(state["results"])==3:
                vals=list(state["results"].values())
                estimate={"request_id":state["request_id"],"correlation_id":props.correlation_id,
                    "well_number":state["well_number"],"currency":"RUB","calculations":vals,
                    "total_cost":round(sum(float(x["cost"]) for x in vals),2),
                    "estimated_duration_days":max(int(x["days"]) for x in vals),"status":"completed"}
                publish(ch,"","repair_estimates",estimate,props.correlation_id)
                print(f"[AGGREGATOR] Итоговая смета: {estimate['total_cost']} RUB, срок {estimate['estimated_duration_days']} дней",flush=True)
                del pending[props.correlation_id]
        ch.basic_ack(method.delivery_tag)
    except Exception as e:
        print(f"[RESULT ERROR] {e}",flush=True); ch.basic_nack(method.delivery_tag,requeue=False)

def consume(queue, callback):
    conn=connect(); ch=conn.channel(); topology(ch); ch.basic_qos(prefetch_count=20)
    ch.basic_consume(queue,on_message_callback=callback)
    print(f"[COORDINATOR] Ожидание {queue}",flush=True); ch.start_consuming()

if __name__=="__main__":
    threading.Thread(target=consume,args=("repair_requests",on_request),daemon=True).start()
    consume("calculation_results",on_result)
