import { Channel } from 'amqplib';

export const BETS_EXCHANGE = 'bets.events';
export const BETS_DLX_EXCHANGE = 'bets.dlx';
export const BETS_RETRY_EXCHANGE = 'bets.retry';

export const TOURNAMENT_QUEUE = 'tournament.bets.queue';
export const TOURNAMENT_RETRY_QUEUE = 'tournament.bets.retry.queue';
export const TOURNAMENT_DLQ = 'tournament.bets.dlq';

export const DLQ_ROUTING_KEY = 'bets.dead';
export const BET_SETTLED_ROUTING_KEY = 'bet.settled';
export const BET_ROLLBACK_ROUTING_KEY = 'bet.rollback';

export interface XDeathEntry {
  queue?: unknown;
  count?: unknown;
  reason?: unknown;
}

export function extractRetryCount(headers?: Record<string, unknown>): number {
  if (!headers) {
    return 0;
  }

  const rawXDeath = headers['x-death'];
  if (!Array.isArray(rawXDeath)) {
    return 0;
  }

  let total = 0;
  for (const item of rawXDeath) {
    if (typeof item === 'object' && item !== null) {
      const entry = item as XDeathEntry;
      if (entry.queue === TOURNAMENT_RETRY_QUEUE && typeof entry.count === 'number' && entry.count > 0) {
        total += entry.count;
      }
    }
  }
  return total;
}

export async function assertRabbitMqTopology(
  channel: Channel,
  retryDelayMs: number,
): Promise<void> {
  await channel.assertExchange(BETS_EXCHANGE, 'topic', { durable: true });
  await channel.assertExchange(BETS_DLX_EXCHANGE, 'direct', { durable: true });
  await channel.assertExchange(BETS_RETRY_EXCHANGE, 'direct', { durable: true });

  await channel.assertQueue(TOURNAMENT_DLQ, { durable: true });
  await channel.bindQueue(TOURNAMENT_DLQ, BETS_DLX_EXCHANGE, DLQ_ROUTING_KEY);

  await channel.assertQueue(TOURNAMENT_RETRY_QUEUE, {
    durable: true,
    arguments: {
      'x-message-ttl': retryDelayMs,
      'x-dead-letter-exchange': BETS_EXCHANGE,
    },
  });
  await channel.bindQueue(TOURNAMENT_RETRY_QUEUE, BETS_RETRY_EXCHANGE, BET_SETTLED_ROUTING_KEY);
  await channel.bindQueue(TOURNAMENT_RETRY_QUEUE, BETS_RETRY_EXCHANGE, BET_ROLLBACK_ROUTING_KEY);

  await channel.assertQueue(TOURNAMENT_QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': BETS_DLX_EXCHANGE,
      'x-dead-letter-routing-key': DLQ_ROUTING_KEY,
    },
  });
  await channel.bindQueue(TOURNAMENT_QUEUE, BETS_EXCHANGE, BET_SETTLED_ROUTING_KEY);
  await channel.bindQueue(TOURNAMENT_QUEUE, BETS_EXCHANGE, BET_ROLLBACK_ROUTING_KEY);
}
