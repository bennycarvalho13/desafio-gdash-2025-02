import json
import time
import requests
import pika


RABBIT_HOST = "rabbitmq"
QUEUE_NAME = "weather.raw"

API_URL = (
    "https://api.open-meteo.com/v1/forecast?"
    "latitude=-30.03&longitude=-51.23&current=temperature_2m,relative_humidity_2m,wind_speed_10m"
)


def connect_rabbitmq():
    """Cria conexão com RabbitMQ (tenta até conseguir)."""
    while True:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBIT_HOST)
            )
            print("Conectado ao RabbitMQ!")
            return connection
        except Exception as e:
            print("RabbitMQ não está pronto, tentando novamente...")
            time.sleep(3)


def fetch_weather():
    """Coleta dados da API Open-Meteo."""
    try:
        response = requests.get(API_URL, timeout=5)
        data = response.json()
        current = data.get("current", {})

        return {
            "temperature": current.get("temperature_2m"),
            "humidity": current.get("relative_humidity_2m"),
            "wind_speed": current.get("wind_speed_10m"),
            "timestamp": current.get("time"),
        }

    except Exception as e:
        print("Erro ao coletar clima:", str(e))
        return None


def main():
    conn = connect_rabbitmq()
    channel = conn.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

    print("Collector iniciado. Enviando dados a cada 10 segundos...")

    while True:
        weather = fetch_weather()
        if weather:
            message = json.dumps(weather)
            channel.basic_publish(
                exchange="",
                routing_key=QUEUE_NAME,
                body=message.encode("utf-8"),
            )
            print("Enviado para fila:", message)
        else:
            print("Nenhum dado obtido. Tentando novamente.")

        time.sleep(10)


if __name__ == "__main__":
    main()
