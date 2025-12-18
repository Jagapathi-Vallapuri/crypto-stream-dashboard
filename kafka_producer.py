import json
import os
from dotenv import load_dotenv
load_dotenv()
import websocket
from kafka import KafkaProducer




bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
topic = os.environ.get("KAFKA_TOPIC", "crypto-stream")
product_ids = ['BTC-USD', 'ETH-USD', 'SOL-USD', 'ADA-USD']

print("Product IDs to stream:", product_ids)
producer = KafkaProducer(
    bootstrap_servers=[bootstrap_servers],
    acks="all",
    retries=5,
    max_in_flight_requests_per_connection=5,
)

def on_open(ws):

    print("--- Connection opened ---")
    sub = {
        "type": "subscribe",
        "product_ids": product_ids,
        "channels": ["ticker"]
    }

    ws.send(json.dumps(sub))


def on_message(ws, message):
    data = json.loads(message)

    if data.get("type") != "ticker":
        return

    record = {
        'time': data.get('time'),
        'symbol': data.get('product_id'),
        'price': data.get('price'),
        'best_bid': data.get('best_bid'),
        'best_ask': data.get('best_ask'),
        'last_size': data.get('last_size'),
        'sequence': data.get('sequence'),
        'trade_id': data.get('trade_id'),
    }
    
    if not record:
        raise ValueError("No data to send to Kafka")
    
    try:
        print(f"Sending record to Kafka: {record}")
        producer.send(topic, json.dumps(record).encode('utf-8'))
    except Exception as e:
        print(f'Failed to send record to Kafka: {e}')


def on_error(ws, err):
    print(f'Error: {err}')

socket_url = 'wss://ws-feed.exchange.coinbase.com'
ws = websocket.WebSocketApp(socket_url,
                            on_open=on_open,
                            on_message=on_message,
                            on_error=on_error)

try:
    ws.run_forever()
except KeyboardInterrupt:
    producer.flush()
    producer.close()
    print("Exiting...")