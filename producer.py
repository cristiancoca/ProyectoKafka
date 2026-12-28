import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

# 1. Configuración de conexión con el broker de Kafka
conf = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'infrastructure-metrics-producer'
}

producer = Producer(conf)
TOPIC = 'server_metrics'

# Listas de valores sintéticos para simular servidores y métricas
SERVERS = ['server-01', 'server-02', 'server-03', 'server-04']
METRICS = ['cpu_usage', 'memory_usage']

# 2. Función que confirma si Kafka recibió el mensaje y en qué partición cayó
def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Fallo en entrega: {err}")
    else:
        print(
            f"[PRODUCER] Enviado a {msg.topic()} | "
            f"Partición: {msg.partition()} | Offset: {msg.offset()} | "
            f"Payload: {msg.value().decode('utf-8')}"
        )

print("Iniciando simulación de métricas cada 2 segundos (Ctrl+C para salir)...")

try:
    while True:
        # Generamos datos aleatorios cumpliendo el esquema pedido
        server_id = random.choice(SERVERS)
        metric_name = random.choice(METRICS)
        value = round(random.uniform(15.0, 99.0), 2)

        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "server_id": server_id,
            "metric_name": metric_name,
            "value": value
        }

        # 3. Enviamos el mensaje usando 'server_id' como Key para repartir entre las 3 particiones
        producer.produce(
            topic=TOPIC,
            key=server_id.encode('utf-8'),
            value=json.dumps(payload).encode('utf-8'),
            callback=delivery_report
        )

        # Procesamos la confirmación de entrega y esperamos 2 segundos
        producer.poll(0)
        time.sleep(2)

except KeyboardInterrupt:
    print("\nDeteniendo el producer...")
finally:
    # Aseguramos que no quede ningún mensaje pendiente en memoria antes de cerrar
    producer.flush()
