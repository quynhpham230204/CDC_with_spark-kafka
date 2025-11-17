from kafka import KafkaConsumer


consumer  = KafkaConsumer("datdepzai", bootstrap_servers = "localhost:9092")

datdepzai = True
while datdepzai:
    msg_pack = consumer.poll(timeout_ms=500)
    for tp, messages in msg_pack.items():
        for message in messages:
            print(message.value.decode('utf-8'))

# loc data de la y ban ghi moi