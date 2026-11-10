import json, os, time, uuid, pika
HOST=os.getenv("RABBITMQ_HOST","localhost"); USER=os.getenv("RABBITMQ_USER","repair_admin")
PASSWORD=os.getenv("RABBITMQ_PASSWORD","RepairLab_26!Qx7")

def main():
    p=pika.ConnectionParameters(HOST,credentials=pika.PlainCredentials(USER,PASSWORD),heartbeat=30)
    conn=pika.BlockingConnection(p); ch=conn.channel()
    ch.exchange_declare("repair.dlx","direct",durable=True)
    for q in ("repair_requests","repair_estimates"):
        dead=q+"_dlq"
        ch.queue_declare(q,durable=True,arguments={"x-dead-letter-exchange":"repair.dlx","x-dead-letter-routing-key":dead})
        ch.queue_declare(dead,durable=True); 
        ch.queue_bind(
        queue=dead,
        exchange="repair.dlx",
        routing_key=dead
    )
    request_id="KR-"+uuid.uuid4().hex[:8].upper()
    req={"request_id":request_id,"well_number":"Скважина № 184","works":[
        {"type":"drilling","quantity":2},{"type":"electrical","quantity":3},{"type":"logistics","quantity":4}]}
    ch.basic_publish("", "repair_requests",json.dumps(req,ensure_ascii=False).encode(),
        pika.BasicProperties(delivery_mode=2,content_type="application/json",message_id=request_id,expiration="600000"),
        mandatory=True)
    print(f"[INITIATOR] Отправлена заявка {request_id}; ожидаю смету...",flush=True)
    result={"received":False}
    def callback(channel,method,props,body):
        result["received"]=True
        print("\\n========== ИТОГОВАЯ СМЕТА ==========",flush=True)
        print(json.dumps(json.loads(body),ensure_ascii=False,indent=2),flush=True)
        print("====================================",flush=True)
        channel.basic_ack(method.delivery_tag)
        channel.stop_consuming()
    ch.basic_consume("repair_estimates",on_message_callback=callback)
    deadline=time.time()+60
    while time.time()<deadline and not result["received"]:
        conn.process_data_events(time_limit=1)
    if not result["received"]: print("[INITIATOR] Тайм-аут: смета не получена за 60 секунд",flush=True)
    conn.close()

if __name__=="__main__": main()
