import pika
import json
import random
import time

def create_tasks():
    tasks = []
    for i in range(1, 11):
        complexity = random.randint(1, 5)
        level = (
            "simple" if complexity <= 2 
            else "media" if complexity <= 4 
            else "compleja"
        )
        task = {
            'task_id': i,
            'complexity': complexity,
            'level': level,
            'description': f'Tarea #{i} nivel {level}'
        }
        tasks.append(task)
    return tasks

def publish_tasks():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host="localhost",
            credentials=pika.PlainCredentials("user", "password")
        )
    )
    channel = connection.channel()
    channel.exchange_declare(exchange='tareas_directas', exchange_type='direct')

    tasks = create_tasks()
    print("=== PRODUCTOR ENRUTAMIENTO INICIADO ===")
    for task in tasks:
        routing_key = task['level']
        message = json.dumps(task)
        channel.basic_publish(
            exchange='tareas_directas',
            routing_key=routing_key,
            body=message,
            properties=pika.BasicProperties(delivery_mode=2)
        )
        print(f"✓ Enviada tarea #{task['task_id']} ({routing_key})")
        time.sleep(0.1)

    connection.close()
    print("\n✓ Todas las tareas han sido enviadas")

if __name__ == '__main__':
    publish_tasks()
