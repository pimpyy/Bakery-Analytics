import { Kafka } from 'kafkajs';

const kafka = new Kafka({ clientId: 'bakery-app', brokers: ['localhost:9092'] });
const producer = kafka.producer();

export async function sendOrderEvent(order) {
  await producer.connect();
  await producer.send({
    topic: 'orders',
    messages: [{ value: JSON.stringify(order) }],
  });
  await producer.disconnect();
}
