import json
import time
from kafka import KafkaProducer
from uuid import uuid4

# Configurações
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'video_processing_queue'

def create_producer():
    """Cria e retorna uma instância do KafkaProducer."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            # Codifica as mensagens como JSON -> bytes
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Produtor Kafka conectado com sucesso!")
        return producer
    except Exception as e:
        print(f"Erro ao conectar o produtor Kafka: {e}")
        return None

def send_video_message(producer, video_id, s3_path):
    """Envia uma mensagem de processamento de vídeo para o tópico Kafka."""
    if not producer:
        print("Produtor não está disponível. Mensagem não enviada.")
        return

    message = {
        'videoId': video_id,
        's3Path': s3_path,
        'timestamp': time.time()
    }

    try:
        # Envia a mensagem para o tópico especificado
        producer.send(TOPIC_NAME, value=message)
        print(f"Mensagem enviada para o tópico '{TOPIC_NAME}': {message}")
        
        # Garante que a mensagem foi realmente enviada antes de sair
        producer.flush()
    except Exception as e:
        print(f"Erro ao enviar mensagem: {e}")

if __name__ == "__main__":
    kafka_producer = create_producer()
    
    if kafka_producer:
        # Simula o upload de um novo vídeo
        video_uuid = str(uuid4())
        video_s3_path = f"s3://pbl-streaming-videos-lucas-pereira/videos/{video_uuid}.mp4"
        
        send_video_message(kafka_producer, video_uuid, video_s3_path)
        
        # Fecha a conexão do produtor
        kafka_producer.close()
        print("Conexão do produtor fechada.")