import json
from kafka import KafkaConsumer

def create_consumer():
    consumer = KafkaConsumer(
        'user-notification',
        bootstrap_servers=['localhost:9092']
    )
    
    return consumer

def run_consumer():
    print("Defining consumer")
    consumer = create_consumer()
    print("Consumer defined")
    
    try:
        for message in consumer:
            data = json.loads(message.value)
            print(type(data)) 
            print(data)
    except Exception as error:
        print(error)
    finally:
        consumer.close()
        
        
if __name__ == "__main__":
    run_consumer()