import 'reflect-metadata';
import { ClientKafka } from '@nestjs/microservices';

const client = new ClientKafka({ client: { brokers: ['localhost:9092'] } });
client.subscribeToResponseOf('orders.get');
await client.connect();
console.log('connected');
process.exit(0);
