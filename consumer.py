import json
import logging
from confluent_kafka import Consumer, KafkaError

# 1. Configuramos el sistema de logs para que muestre la hora y el nivel (INFO o WARNING)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger("MetricsMonitor")

# 2. Configuración del Consumer y su Consumer Group
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'metrics-monitoring-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
TOPIC = 'server_metrics'
consumer.subscribe([TOPIC])

THRESHOLD = 80.0

logger.info("Consumer iniciado en 'metrics-monitoring-group'. Esperando eventos...")

try:
    while True:
        # 3. Consultamos si llegaron mensajes nuevos (espera máximo 1 segundo por ciclo)
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            logger.error(f"Error de Kafka: {msg.error()}")
            break

        # 4. Decodificamos el JSON recibido
        event = json.loads(msg.value().decode('utf-8'))
        server_id = event['server_id']
        metric_name = event['metric_name']
        value = event['value']
        partition = msg.partition()

        # 5. Evaluamos el umbral pedido (> 80)
        if value > THRESHOLD:
            logger.warning(
                f"🚨 ALERTA DE UMBRAL SUPERADO [Partición {partition}] -> "
                f"Servidor: {server_id} | Métrica: {metric_name} | Valor: {value}% (Umbral: >{THRESHOLD}%)"
            )
        else:
            logger.info(
                f"OK [Partición {partition}] -> "
                f"Servidor: {server_id} | Métrica: {metric_name} | Valor: {value}%"
            )

except KeyboardInterrupt:
    logger.info("Deteniendo consumer...")
finally:
    consumer.close()
