import { Injectable, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { ConfirmChannel, ConsumeMessage } from 'amqplib';
import { parseBetEventPayload, PoisonPillError } from '../bets/bet-event.schema';
import { BetsService } from '../bets/bets.service';
import { JsonLoggerService } from '../common/logger/json-logger.service';
import { AppConfigService } from '../config/config.service';
import { RabbitMqService } from './rabbitmq.service';
import {
  BET_ROLLBACK_ROUTING_KEY,
  BET_SETTLED_ROUTING_KEY,
  BETS_RETRY_EXCHANGE,
  extractRetryCount,
  TOURNAMENT_QUEUE,
} from './rabbitmq.topology';

export type MessageClassification = 'poison_pill' | 'transient_error';

export function classifyProcessingError(error: unknown): MessageClassification {
  if (error instanceof PoisonPillError) {
    return 'poison_pill';
  }
  return 'transient_error';
}

function extractLogIds(raw: unknown): { betId?: string; playerId?: string } {
  if (typeof raw !== 'object' || raw === null) {
    return {};
  }
  const record = raw as Record<string, unknown>;
  const betId = typeof record['betId'] === 'string' ? record['betId'] : undefined;
  const playerId = typeof record['playerId'] === 'string' ? record['playerId'] : undefined;
  return { betId, playerId };
}

@Injectable()
export class BetConsumerService implements OnApplicationBootstrap, OnModuleDestroy {
  private consumerTag: string | null = null;
  private shuttingDown = false;
  private readonly inFlight = new Set<Promise<void>>();

  constructor(
    private readonly rabbitMq: RabbitMqService,
    private readonly betsService: BetsService,
    private readonly config: AppConfigService,
    private readonly logger: JsonLoggerService,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    const channel = this.rabbitMq.getChannel();
    const { consumerTag } = await channel.consume(
      TOURNAMENT_QUEUE,
      (msg) => {
        if (!msg) {
          return;
        }
        const task = this.handleMessage(channel, msg).finally(() => {
          this.inFlight.delete(task);
        });
        this.inFlight.add(task);
      },
      { noAck: false },
    );

    this.consumerTag = consumerTag;
    this.logger.logEvent(
      'info',
      `Consuming messages from ${TOURNAMENT_QUEUE}`,
      { event: 'rmq.consumer.started', consumerTag },
      'BetConsumerService',
    );
  }

  async onModuleDestroy(): Promise<void> {
    this.shuttingDown = true;

    if (this.consumerTag && this.rabbitMq.isConnected()) {
      try {
        await this.rabbitMq.getChannel().cancel(this.consumerTag);
      } catch {
        // Channel may already be closing
      }
      this.consumerTag = null;
    }

    if (this.inFlight.size > 0) {
      this.logger.logEvent(
        'info',
        `Waiting for ${this.inFlight.size} in-flight message(s) to settle`,
        { event: 'rmq.consumer.draining', inFlightCount: this.inFlight.size },
        'BetConsumerService',
      );
      await Promise.allSettled([...this.inFlight]);
    }

    this.logger.logEvent(
      'info',
      'RabbitMQ consumer stopped cleanly',
      { event: 'rmq.consumer.stopped' },
      'BetConsumerService',
    );
  }

  async handleMessage(channel: ConfirmChannel, msg: ConsumeMessage): Promise<void> {
    if (this.shuttingDown) {
      channel.nack(msg, false, true);
      return;
    }

    const routingKey = msg.fields.routingKey;
    let parsedJson: unknown;

    try {
      try {
        parsedJson = JSON.parse(msg.content.toString('utf8'));
      } catch {
        throw new PoisonPillError('Malformed JSON payload');
      }

      if (
        routingKey !== BET_SETTLED_ROUTING_KEY &&
        routingKey !== BET_ROLLBACK_ROUTING_KEY
      ) {
        throw new PoisonPillError(`Unsupported routing key: ${routingKey}`);
      }

      const payload = parseBetEventPayload(parsedJson);

      if (routingKey === BET_SETTLED_ROUTING_KEY) {
        await this.betsService.processBetSettled(payload);
      } else {
        await this.betsService.processBetRollback(payload);
      }

      channel.ack(msg);
    } catch (error: unknown) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      const ids = extractLogIds(parsedJson);
      const classification = classifyProcessingError(error);

      if (classification === 'poison_pill') {
        this.logger.logEvent(
          'error',
          'Poison pill message rejected to DLQ',
          {
            event: 'rmq.poison_pill',
            routingKey,
            ...ids,
            error: errorMessage,
          },
          'BetConsumerService',
        );
        channel.nack(msg, false, false);
        return;
      }

      const retryCount = extractRetryCount(msg.properties.headers);

      if (retryCount < this.config.maxRetries) {
        this.logger.logEvent(
          'warn',
          'Transient error processing message; scheduling retry',
          {
            event: 'rmq.retry',
            routingKey,
            retryCount: retryCount + 1,
            maxRetries: this.config.maxRetries,
            ...ids,
            error: errorMessage,
          },
          'BetConsumerService',
        );

        try {
          await this.publishToRetry(channel, routingKey, msg);
          channel.ack(msg);
        } catch (retryPublishError: unknown) {
          const retryErrMsg =
            retryPublishError instanceof Error
              ? retryPublishError.message
              : String(retryPublishError);
          this.logger.logEvent(
            'error',
            'Failed to publish message to retry exchange; requeuing original',
            {
              event: 'rmq.retry.publish_failed',
              routingKey,
              ...ids,
              error: retryErrMsg,
            },
            'BetConsumerService',
          );
          try {
            channel.nack(msg, false, true);
          } catch {
            // Channel closed; unacked message will be requeued by broker
          }
        }
        return;
      }

      this.logger.logEvent(
        'error',
        'Max retries exhausted; sending message to DLQ',
        {
          event: 'rmq.dlq',
          routingKey,
          retryCount,
          maxRetries: this.config.maxRetries,
          ...ids,
          error: errorMessage,
        },
        'BetConsumerService',
      );
      channel.nack(msg, false, false);
    }
  }

  private async publishToRetry(
    channel: ConfirmChannel,
    routingKey: string,
    msg: ConsumeMessage,
  ): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      channel.publish(
        BETS_RETRY_EXCHANGE,
        routingKey,
        msg.content,
        {
          headers: msg.properties.headers ?? {},
          contentType:
            typeof msg.properties.contentType === 'string'
              ? msg.properties.contentType
              : 'application/json',
          messageId:
            typeof msg.properties.messageId === 'string'
              ? msg.properties.messageId
              : undefined,
          correlationId:
            typeof msg.properties.correlationId === 'string'
              ? msg.properties.correlationId
              : undefined,
          persistent: true,
        },
        (err) => {
          if (err) {
            reject(err instanceof Error ? err : new Error(String(err)));
          } else {
            resolve();
          }
        },
      );
    });
  }
}
