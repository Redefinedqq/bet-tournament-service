import { ConfirmChannel, ConsumeMessage, Options, Replies } from 'amqplib';
import { PoisonPillError } from '../../src/bets/bet-event.schema';
import { BetsService } from '../../src/bets/bets.service';
import { JsonLoggerService } from '../../src/common/logger/json-logger.service';
import { AppConfigService } from '../../src/config/config.service';
import {
  BetConsumerService,
  classifyProcessingError,
} from '../../src/messaging/bet-consumer.service';
import { RabbitMqService } from '../../src/messaging/rabbitmq.service';
import {
  BETS_RETRY_EXCHANGE,
  extractRetryCount,
  TOURNAMENT_RETRY_QUEUE,
} from '../../src/messaging/rabbitmq.topology';

function buildConsumeMessage(
  routingKey: string,
  body: string,
  headers: Record<string, unknown> = {},
): ConsumeMessage {
  return {
    content: Buffer.from(body, 'utf8'),
    fields: {
      consumerTag: 'ctag-1',
      deliveryTag: 1,
      redelivered: false,
      exchange: 'bets.events',
      routingKey,
    },
    properties: {
      contentType: 'application/json',
      contentEncoding: undefined,
      headers,
      deliveryMode: 2,
      priority: undefined,
      correlationId: undefined,
      replyTo: undefined,
      expiration: undefined,
      messageId: 'msg-1',
      timestamp: undefined,
      type: undefined,
      userId: undefined,
      appId: undefined,
      clusterId: undefined,
    },
  };
}

describe('BetConsumerService & RabbitMQ retry helpers', () => {
  it('extracts retry count only from tournament.bets.retry.queue x-death entries', () => {
    expect(extractRetryCount(undefined)).toBe(0);
    expect(extractRetryCount({})).toBe(0);
    expect(extractRetryCount({ 'x-death': 'invalid' })).toBe(0);
    expect(
      extractRetryCount({
        'x-death': [
          { queue: 'other.queue', count: 5 },
          { queue: TOURNAMENT_RETRY_QUEUE, count: 2 },
        ],
      }),
    ).toBe(2);
  });

  it('classifies PoisonPillError separately from transient errors', () => {
    expect(classifyProcessingError(new PoisonPillError('bad payload'))).toBe('poison_pill');
    expect(classifyProcessingError(new Error('ECONNREFUSED'))).toBe('transient_error');
  });

  describe('handleMessage routing & ack/nack behavior', () => {
    let channel: jest.Mocked<Pick<ConfirmChannel, 'ack' | 'nack' | 'publish'>>;
    let betsService: jest.Mocked<Pick<BetsService, 'processBetSettled' | 'processBetRollback'>>;
    let consumer: BetConsumerService;

    beforeEach(() => {
      const config = new AppConfigService({
        DATABASE_URL: 'postgresql://postgres:postgres@localhost:5432/bet_tournament',
        RABBITMQ_URL: 'amqp://guest:guest@localhost:5672',
        MAX_RETRIES: '3',
      });
      const logger = {
        log: jest.fn(),
        error: jest.fn(),
        warn: jest.fn(),
        debug: jest.fn(),
        verbose: jest.fn(),
        logEvent: jest.fn(),
      } as unknown as JsonLoggerService;

      betsService = {
        processBetSettled: jest.fn(),
        processBetRollback: jest.fn(),
      };

      const rabbitMq = {
        isConnected: jest.fn().mockReturnValue(true),
      } as unknown as RabbitMqService;

      channel = {
        ack: jest.fn(),
        nack: jest.fn(),
        publish: jest.fn(
          (
            _ex: string,
            _rk: string,
            _content: Buffer,
            _opts?: Options.Publish,
            cb?: (err: unknown, ok: Replies.Empty) => void,
          ) => {
            if (cb) {
              cb(null, {});
            }
            return true;
          },
        ),
      };

      consumer = new BetConsumerService(
        rabbitMq,
        betsService as unknown as BetsService,
        config,
        logger,
      );
    });

    it('nacks poison pills immediately to DLQ without retrying', async () => {
      const malformedMsg = buildConsumeMessage('bet.settled', '{bad-json');
      await consumer.handleMessage(malformedMsgChannel(channel), malformedMsg);
      expect(channel.nack).toHaveBeenCalledWith(malformedMsg, false, false);
      expect(channel.publish).not.toHaveBeenCalled();

      channel.nack.mockClear();
      const badKeyMsg = buildConsumeMessage(
        'bet.unknown',
        JSON.stringify({
          betId: 'b1',
          playerId: 'p1',
          currency: 'USD',
          stake: 1,
          winAmount: 2,
          settledAt: '2026-12-04T12:00:00Z',
        }),
      );
      await consumer.handleMessage(malformedMsgChannel(channel), badKeyMsg);
      expect(channel.nack).toHaveBeenCalledWith(badKeyMsg, false, false);
    });

    it('publishes transient errors to retry exchange when retryCount < MAX_RETRIES', async () => {
      betsService.processBetSettled.mockRejectedValueOnce(new Error('DB connection lost'));
      const msg = buildConsumeMessage(
        'bet.settled',
        JSON.stringify({
          betId: 'b1',
          playerId: 'p1',
          currency: 'USD',
          stake: 10,
          winAmount: 20,
          settledAt: '2026-12-04T12:00:00Z',
        }),
        { 'x-death': [{ queue: TOURNAMENT_RETRY_QUEUE, count: 1 }] },
      );

      await consumer.handleMessage(malformedMsgChannel(channel), msg);

      expect(channel.publish).toHaveBeenCalledWith(
        BETS_RETRY_EXCHANGE,
        'bet.settled',
        msg.content,
        expect.objectContaining({ persistent: true }),
        expect.any(Function),
      );
      expect(channel.ack).toHaveBeenCalledWith(msg);
      expect(channel.nack).not.toHaveBeenCalled();
    });

    it('nacks to DLQ once retryCount reaches MAX_RETRIES', async () => {
      betsService.processBetSettled.mockRejectedValueOnce(new Error('DB still down'));
      const msg = buildConsumeMessage(
        'bet.settled',
        JSON.stringify({
          betId: 'b1',
          playerId: 'p1',
          currency: 'USD',
          stake: 10,
          winAmount: 20,
          settledAt: '2026-12-04T12:00:00Z',
        }),
        { 'x-death': [{ queue: TOURNAMENT_RETRY_QUEUE, count: 3 }] },
      );

      await consumer.handleMessage(malformedMsgChannel(channel), msg);

      expect(channel.publish).not.toHaveBeenCalled();
      expect(channel.nack).toHaveBeenCalledWith(msg, false, false);
    });
  });
});

function malformedMsgChannel(
  ch: jest.Mocked<Pick<ConfirmChannel, 'ack' | 'nack' | 'publish'>>,
): ConfirmChannel {
  return ch as unknown as ConfirmChannel;
}
