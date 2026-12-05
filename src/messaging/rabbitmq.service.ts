import { Injectable, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import * as amqplib from 'amqplib';
import { ChannelModel, ConfirmChannel } from 'amqplib';
import { JsonLoggerService } from '../common/logger/json-logger.service';
import { AppConfigService } from '../config/config.service';
import { assertRabbitMqTopology } from './rabbitmq.topology';

@Injectable()
export class RabbitMqService implements OnModuleInit, OnApplicationShutdown {
  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private connected = false;
  private closing = false;

  constructor(
    private readonly config: AppConfigService,
    private readonly logger: JsonLoggerService,
  ) {}

  async onModuleInit(): Promise<void> {
    await this.connect();
  }

  async onApplicationShutdown(): Promise<void> {
    await this.close();
  }

  isConnected(): boolean {
    return this.connected && this.connection !== null && this.channel !== null;
  }

  getChannel(): ConfirmChannel {
    if (!this.channel) {
      throw new Error('RabbitMQ channel is not initialized');
    }
    return this.channel;
  }

  async connect(): Promise<void> {
    const maxAttempts = 5;
    let lastError: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        const connection = await amqplib.connect(this.config.rabbitmqUrl);
        connection.on('close', () => {
          this.connected = false;
          if (!this.closing) {
            this.logger.logEvent(
              'warn',
              'RabbitMQ connection closed unexpectedly',
              { event: 'rmq.connection.closed' },
              'RabbitMqService',
            );
          }
        });
        connection.on('error', (err: Error) => {
          this.connected = false;
          this.logger.logEvent(
            'error',
            'RabbitMQ connection error',
            { event: 'rmq.connection.error', error: err.message },
            'RabbitMqService',
          );
        });

        const channel = await connection.createConfirmChannel();
        channel.on('close', () => {
          this.connected = false;
        });
        channel.on('error', (err: Error) => {
          this.connected = false;
          this.logger.logEvent(
            'error',
            'RabbitMQ channel error',
            { event: 'rmq.channel.error', error: err.message },
            'RabbitMqService',
          );
        });

        await assertRabbitMqTopology(channel, this.config.retryDelayMs);
        await channel.prefetch(this.config.rmqPrefetch);

        this.connection = connection;
        this.channel = channel;
        this.connected = true;

        this.logger.logEvent(
          'info',
          'RabbitMQ connection, confirm channel, and topology ready',
          {
            event: 'rmq.ready',
            prefetch: this.config.rmqPrefetch,
            retryDelayMs: this.config.retryDelayMs,
          },
          'RabbitMqService',
        );
        return;
      } catch (error: unknown) {
        lastError = error;
        if (attempt < maxAttempts) {
          await new Promise((resolve) => setTimeout(resolve, 500 * attempt));
        }
      }
    }

    throw lastError instanceof Error
      ? lastError
      : new Error('Failed to connect to RabbitMQ');
  }

  async close(): Promise<void> {
    this.closing = true;
    this.connected = false;

    const channel = this.channel;
    const connection = this.connection;
    this.channel = null;
    this.connection = null;

    if (channel) {
      try {
        await channel.close();
      } catch {
        // Channel might already be closed
      }
    }

    if (connection) {
      try {
        await connection.close();
      } catch {
        // Connection might already be closed
      }
    }

    this.logger.logEvent(
      'info',
      'RabbitMQ channel and connection closed cleanly',
      { event: 'rmq.closed' },
      'RabbitMqService',
    );
  }
}
