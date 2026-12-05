import { Controller, Get, ServiceUnavailableException } from '@nestjs/common';
import { DatabaseService } from '../database/database.service';
import { RabbitMqService } from '../messaging/rabbitmq.service';

export interface HealthStatusResponse {
  status: 'ok' | 'degraded';
  postgres: 'up' | 'down';
  rabbitmq: 'up' | 'down';
}

@Controller('health')
export class HealthController {
  constructor(
    private readonly database: DatabaseService,
    private readonly rabbitMq: RabbitMqService,
  ) {}

  @Get()
  async getHealth(): Promise<HealthStatusResponse> {
    const pgUp = await this.database.ping();
    const rmqUp = this.rabbitMq.isConnected();

    const body: HealthStatusResponse = {
      status: pgUp && rmqUp ? 'ok' : 'degraded',
      postgres: pgUp ? 'up' : 'down',
      rabbitmq: rmqUp ? 'up' : 'down',
    };

    if (!pgUp || !rmqUp) {
      throw new ServiceUnavailableException(body);
    }

    return body;
  }
}
