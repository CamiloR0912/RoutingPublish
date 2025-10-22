import pika
import json
import sys
import time

def process_task(task):
    print(f"[{task['level'].upper()}] Procesando tarea #{task['task_id']} ({task['description']})")
    time.sleep(task['complexity'])
    print(f"[{task['level'].upper()}] ✓ Tarea #{task['task_id']} completada\n")

def start_worker(severities):
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host="localhost",
            credentials=pika.PlainCredentials("user", "password")
        )
    )
    channel = connection.channel()
    channel.exchange_declare(exchange='tareas_directas', exchange_type='direct')
    result = channel.queue_declare(queue='', exclusive=True)
    queue_name = result.method.queue

    for severity in severities:
        channel.queue_bind(exchange='tareas_directas', queue=queue_name, routing_key=severity)
        print(f"[+] Worker suscrito a tareas tipo '{severity}'")

    def callback(ch, method, properties, body):
        task = json.loads(body)
        process_task(task)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=callback)
    print("=== WORKER ENRUTAMIENTO INICIADO ===\nEsperando tareas...\n")
    channel.start_consuming()

if __name__ == '__main__':
    severities = sys.argv[1:] or ["simple"]
    start_worker(severities)
