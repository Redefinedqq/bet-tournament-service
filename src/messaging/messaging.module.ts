import { Module } from '@nestjs/common';
import { BetsModule } from '../bets/bets.module';
import { BetConsumerService } from './bet-consumer.service';
import { RabbitMqService } from './rabbitmq.service';

@Module({
  imports: [BetsModule],
  providers: [RabbitMqService, BetConsumerService],
  exports: [RabbitMqService],
})
export class MessagingModule {}
