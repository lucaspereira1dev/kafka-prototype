import json
from kafka import KafkaConsumer
import time

# Configurações
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'video_processing_queue'
CONSUMER_GROUP = 'video_processing_workers'

def create_consumer():
    """Cria e retorna uma instância do KafkaConsumer."""
    try:
        consumer = KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=CONSUMER_GROUP,
            # Começa a ler do início do tópico se for um novo consumidor
            auto_offset_reset='earliest',
            # Decodifica as mensagens de bytes -> JSON
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        print("Consumidor Kafka conectado e escutando o tópico!")
        return consumer
    except Exception as e:
        print(f"Erro ao conectar o consumidor Kafka: {e}")
        return None

def process_messages(consumer):
    """Consome mensagens do tópico e simula o processamento."""
    if not consumer:
        print("Consumidor não está disponível.")
        return

    print(f"Aguardando novas mensagens no tópico '{TOPIC_NAME}'...")
    for message in consumer:
        video_info = message.value
        print("\n--- Nova mensagem recebida! ---")
        print(f"Iniciando processamento para o vídeo ID: {video_info.get('videoId')}")
        print(f"Caminho do arquivo no S3: {video_info.get('s3Path')}")
        
        # Simula um trabalho demorado (ex: transcodificação)
        print("Processando... (simulando trabalho por 3 segundos)")
        time.sleep(3)
        
        print(f"Processamento do vídeo {video_info.get('videoId')} concluído.")
        print("---------------------------------")


if __name__ == "__main__":
    kafka_consumer = create_consumer()
    if kafka_consumer:
        process_messages(kafka_consumer)