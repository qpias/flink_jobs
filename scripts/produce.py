import argparse
import time
from kafka import KafkaProducer

def produce(broker, topic):
    producer = KafkaProducer(
        bootstrap_servers=broker,
        value_serializer=lambda v: v.encode('utf-8')
    )
    
    messages = [
        "hello world",
        "hello flink",
        "flink world",
        "streaming is fun",
        "kafka and flink are powerful"
    ]
    
    print(f"Producing messages to topic '{topic}' at {broker}...")
    try:
        for msg in messages:
            print(f"Sending: {msg}")
            producer.send(topic, value=msg)
            time.sleep(1)
        producer.flush()
        print("Done.")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Produce messages to Kafka")
    parser.add_argument("--broker", default="localhost:9092", help="Kafka broker address")
    parser.add_argument("--topic", default="input_topic", help="Kafka topic name")
    args = parser.parse_args()
    
    produce(args.broker, args.topic)
