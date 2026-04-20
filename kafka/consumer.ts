import { Kafka } from 'kafkajs';

const kafka = new Kafka({ clientId: 'bakery-consumer', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'order-group' });

export async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      console.log(`Received order event: ${message.value.toString()}`);
    },
  });
}
