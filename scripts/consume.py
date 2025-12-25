import argparse
from kafka import KafkaConsumer

def consume(broker, topic):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=broker,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda x: x.decode('utf-8')
    )
    
    print(f"Consuming messages from topic '{topic}' at {broker}...")
    print("Press Ctrl+C to stop.")
    
    try:
        for message in consumer:
            print(f"Received: {message.value}")
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"Error: {e}")
    finally:
        consumer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consume messages from Kafka")
    parser.add_argument("--broker", default="localhost:9092", help="Kafka broker address")
    parser.add_argument("--topic", default="output_topic", help="Kafka topic name")
    args = parser.parse_args()
    
    consume(args.broker, args.topic)
