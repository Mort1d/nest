import 'reflect-metadata';
import { Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { EventPattern, Transport } from '@nestjs/microservices';

@Controller()
class AppController {
  @EventPattern('orders.created')
  onOrderCreated() {}
}

@Module({ controllers: [AppController] })
class AppModule {}

const app = await NestFactory.createMicroservice(AppModule, {
  transport: Transport.KAFKA,
  options: { client: { brokers: ['localhost:9092'] } },
});
await app.listen();
console.log('listening');
process.exit(0);
