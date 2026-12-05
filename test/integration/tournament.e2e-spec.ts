import { INestApplication } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import * as amqplib from 'amqplib';
import { ChannelModel, ConfirmChannel } from 'amqplib';
import { Pool } from 'pg';
import request from 'supertest';
import { AppModule } from '../../src/app.module';
import { BetsRepository } from '../../src/bets/bets.repository';
import { Decimal } from '../../src/common/decimal';
import { JsonLoggerService } from '../../src/common/logger/json-logger.service';
import { DatabaseService } from '../../src/database/database.service';
import { LeaderboardResponse } from '../../src/leaderboard/leaderboard.repository';
import { RabbitMqService } from '../../src/messaging/rabbitmq.service';
import {
  BET_ROLLBACK_ROUTING_KEY,
  BET_SETTLED_ROUTING_KEY,
  BETS_EXCHANGE,
  TOURNAMENT_DLQ,
  TOURNAMENT_QUEUE,
  TOURNAMENT_RETRY_QUEUE,
} from '../../src/messaging/rabbitmq.topology';

const POSTGRES_HOST_PORT = process.env['POSTGRES_HOST_PORT'] ?? '5432';
const RABBITMQ_HOST_PORT = process.env['RABBITMQ_HOST_PORT'] ?? '5672';

const DATABASE_URL =
  process.env['DATABASE_URL'] ??
  `postgresql://postgres:postgres@localhost:${POSTGRES_HOST_PORT}/bet_tournament`;
const RABBITMQ_URL =
  process.env['RABBITMQ_URL'] ?? `amqp://guest:guest@localhost:${RABBITMQ_HOST_PORT}`;

async function waitForCondition(
  predicate: () => Promise<boolean>,
  timeoutMs = 15000,
  intervalMs = 100,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function publishMsg(
  channel: ConfirmChannel,
  routingKey: string,
  payload: Record<string, unknown> | Buffer,
): Promise<void> {
  const body = Buffer.isBuffer(payload)
    ? payload
    : Buffer.from(JSON.stringify(payload), 'utf8');
  await new Promise<void>((resolve, reject) => {
    channel.publish(
      BETS_EXCHANGE,
      routingKey,
      body,
      { persistent: true, contentType: 'application/json' },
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

describe('Bet Tournament Service Integration (PostgreSQL + RabbitMQ)', () => {
  let pgPool: Pool;
  let rmqConn: ChannelModel;
  let rmqChannel: ConfirmChannel;
  let app: INestApplication;

  async function bootApp(fxRatesJson?: string): Promise<INestApplication> {
    process.env['NODE_ENV'] = 'test';
    process.env['PORT'] = '3001';
    process.env['DATABASE_URL'] = DATABASE_URL;
    process.env['RABBITMQ_URL'] = RABBITMQ_URL;
    process.env['RMQ_PREFETCH'] = '10';
    process.env['RETRY_DELAY_MS'] = '250';
    process.env['MAX_RETRIES'] = '3';
    if (fxRatesJson) {
      process.env['FX_RATES_JSON'] = fxRatesJson;
    } else {
      delete process.env['FX_RATES_JSON'];
    }

    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    })
      .setLogger(new JsonLoggerService())
      .compile();

    const nestApp = moduleRef.createNestApplication();
    nestApp.enableShutdownHooks();
    await nestApp.init();
    return nestApp;
  }

  async function resetInfraState(): Promise<void> {
    await pgPool.query('TRUNCATE TABLE bets, player_scores');
    await rmqChannel.purgeQueue(TOURNAMENT_QUEUE).catch(() => undefined);
    await rmqChannel.purgeQueue(TOURNAMENT_RETRY_QUEUE).catch(() => undefined);
    await rmqChannel.purgeQueue(TOURNAMENT_DLQ).catch(() => undefined);
  }

  beforeAll(async () => {
    pgPool = new Pool({ connectionString: DATABASE_URL });
    rmqConn = await amqplib.connect(RABBITMQ_URL);
    rmqChannel = await rmqConn.createConfirmChannel();

    // Ensure retry queue can be asserted with test RETRY_DELAY_MS=250
    await rmqChannel.deleteQueue(TOURNAMENT_RETRY_QUEUE).catch(() => undefined);
    await rmqChannel.deleteQueue(TOURNAMENT_QUEUE).catch(() => undefined);
    await rmqChannel.deleteQueue(TOURNAMENT_DLQ).catch(() => undefined);

    app = await bootApp();
  });

  beforeEach(async () => {
    await resetInfraState();
  });

  afterAll(async () => {
    if (app) {
      await app.close();
    }
    if (rmqChannel) {
      // Remove test-TTL queue so next dev/docker run uses its configured TTL cleanly
      await rmqChannel.deleteQueue(TOURNAMENT_RETRY_QUEUE).catch(() => undefined);
      await rmqChannel.close().catch(() => undefined);
    }
    if (rmqConn) {
      await rmqConn.close().catch(() => undefined);
    }
    if (pgPool) {
      await pgPool.end();
    }
  });

  it('handles duplicate bet.settled idempotently', async () => {
    const payload = {
      betId: 'int-dup-1',
      playerId: 'player-dup',
      currency: 'EUR',
      stake: 10,
      winAmount: 100,
      settledAt: '2026-12-04T10:00:00.000Z',
    };

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, payload);
    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, payload);

    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-dup'],
      );
      return res.rowCount === 1;
    });
    await new Promise((r) => setTimeout(r, 200));

    const scoreRes = await pgPool.query<{ points: string }>(
      'SELECT points FROM player_scores WHERE player_id = $1',
      ['player-dup'],
    );
    expect(scoreRes.rows[0]?.points).toBe('108.000000');
  });

  it('treats winAmount = 0 as settled in bets without creating a player_scores row', async () => {
    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, {
      betId: 'int-zero-1',
      playerId: 'player-zero',
      currency: 'USD',
      stake: 50,
      winAmount: 0,
      settledAt: '2026-12-04T10:00:00.000Z',
    });

    await waitForCondition(async () => {
      const res = await pgPool.query('SELECT 1 FROM bets WHERE bet_id = $1', ['int-zero-1']);
      return res.rowCount === 1;
    });

    const scoreRes = await pgPool.query(
      'SELECT 1 FROM player_scores WHERE player_id = $1',
      ['player-zero'],
    );
    expect(scoreRes.rowCount).toBe(0);

    const server = app.getHttpServer() as Parameters<typeof request>[0];
    const httpRes = await request(server)
      .get('/leaderboard')
      .set('X-Player-Id', 'player-zero')
      .expect(200);

    const body = httpRes.body as LeaderboardResponse;
    expect(body.player).toEqual({
      playerId: 'player-zero',
      points: '0',
      rank: null,
    });
  });

  it('handles out-of-order bet.rollback before bet.settled using tombstone semantics', async () => {
    const bet = {
      betId: 'int-ooo-1',
      playerId: 'player-ooo',
      currency: 'GBP',
      stake: 20,
      winAmount: 100,
      settledAt: '2026-12-04T10:00:00.000Z',
    };

    await publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, bet);
    await waitForCondition(async () => {
      const res = await pgPool.query<{ status: string }>(
        'SELECT status FROM bets WHERE bet_id = $1',
        ['int-ooo-1'],
      );
      return res.rows[0]?.status === 'ROLLED_BACK';
    });

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, bet);
    await new Promise((r) => setTimeout(r, 250));

    const betRes = await pgPool.query<{ status: string; points_awarded: string }>(
      'SELECT status, points_awarded FROM bets WHERE bet_id = $1',
      ['int-ooo-1'],
    );
    expect(betRes.rows[0]?.status).toBe('ROLLED_BACK');
    expect(betRes.rows[0]?.points_awarded).toBe('0.000000');

    const scoreRes = await pgPool.query(
      'SELECT 1 FROM player_scores WHERE player_id = $1',
      ['player-ooo'],
    );
    expect(scoreRes.rowCount).toBe(0);
  });

  it('cleans up player_scores row when partial rollbacks bring points to exactly zero', async () => {
    const bet1 = {
      betId: 'int-rb-1',
      playerId: 'player-rb-zero',
      currency: 'USD',
      stake: 10,
      winAmount: 50,
      settledAt: '2026-12-04T10:00:00.000Z',
    };
    const bet2 = {
      betId: 'int-rb-2',
      playerId: 'player-rb-zero',
      currency: 'USD',
      stake: 10,
      winAmount: 30,
      settledAt: '2026-12-04T10:01:00.000Z',
    };

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, bet1);
    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, bet2);

    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-rb-zero'],
      );
      return res.rows[0]?.points === '80.000000';
    });

    await publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, bet1);
    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-rb-zero'],
      );
      return res.rows[0]?.points === '30.000000';
    });

    await publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, bet2);
    await publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, bet2);

    await waitForCondition(async () => {
      const res = await pgPool.query(
        'SELECT 1 FROM player_scores WHERE player_id = $1',
        ['player-rb-zero'],
      );
      return res.rowCount === 0;
    });
  });

  it('processes concurrent batch and simultaneous settle+rollback without deadlocks or negative scores', async () => {
    await Promise.all(
      Array.from({ length: 25 }, (_, i) =>
        publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, {
          betId: `int-batch-${i}`,
          playerId: 'player-batch',
          currency: 'USD',
          stake: 5,
          winAmount: 4.5,
          settledAt: `2026-12-04T10:00:${String(i).padStart(2, '0')}.000Z`,
        }),
      ),
    );

    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-batch'],
      );
      return res.rows[0]?.points === '112.500000';
    });

    const raceBet = {
      betId: 'int-race-1',
      playerId: 'player-race',
      currency: 'USD',
      stake: 10,
      winAmount: 100,
      settledAt: '2026-12-04T10:05:00.000Z',
    };

    await Promise.all([
      publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, raceBet),
      publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, raceBet),
    ]);

    await waitForCondition(async () => {
      const res = await pgPool.query<{ status: string }>(
        'SELECT status FROM bets WHERE bet_id = $1',
        ['int-race-1'],
      );
      return res.rows[0]?.status === 'ROLLED_BACK';
    });
    await new Promise((r) => setTimeout(r, 200));

    const raceScore = await pgPool.query(
      'SELECT 1 FROM player_scores WHERE player_id = $1',
      ['player-race'],
    );
    expect(raceScore.rowCount).toBe(0);
  });

  it('protects FX snapshot on rollback even if FX_RATES_JSON changes between settle and rollback', async () => {
    const eurBet = {
      betId: 'int-fx-snap-1',
      playerId: 'player-fx',
      currency: 'EUR',
      stake: 10,
      winAmount: 100,
      settledAt: '2026-12-04T10:00:00.000Z',
    };

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, eurBet);
    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-fx'],
      );
      return res.rows[0]?.points === '108.000000';
    });

    await app.close();
    app = await bootApp(JSON.stringify({ USD: '1', EUR: '1.50' }));

    await publishMsg(rmqChannel, BET_ROLLBACK_ROUTING_KEY, eurBet);
    await waitForCondition(async () => {
      const res = await pgPool.query<{ status: string }>(
        'SELECT status FROM bets WHERE bet_id = $1',
        ['int-fx-snap-1'],
      );
      return res.rows[0]?.status === 'ROLLED_BACK';
    });

    const scoreRes = await pgPool.query(
      'SELECT 1 FROM player_scores WHERE player_id = $1',
      ['player-fx'],
    );
    expect(scoreRes.rowCount).toBe(0);

    await app.close();
    app = await bootApp();
  });

  it('routes poison pills immediately to DLQ without retrying', async () => {
    await publishMsg(
      rmqChannel,
      BET_SETTLED_ROUTING_KEY,
      Buffer.from('{not-json', 'utf8'),
    );
    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, {
      betId: 'int-bad-ccy',
      playerId: 'p-bad',
      currency: 'ZZZ',
      stake: 10,
      winAmount: 10,
      settledAt: '2026-12-04T10:00:00.000Z',
    });

    await waitForCondition(async () => {
      const dlq = await rmqChannel.checkQueue(TOURNAMENT_DLQ);
      return dlq.messageCount === 2;
    });
  });

  it('retries transient DB failures 3 times via retry TTL + x-death before routing to DLQ, and recovers if transient clears', async () => {
    const repo = app.get(BetsRepository);
    const spy = jest.spyOn(repo, 'applySettled');

    // Case A: Fail 2 times, succeed on 3rd attempt (retry #2)
    spy
      .mockRejectedValueOnce(new Error('Simulated transient PG error #1'))
      .mockRejectedValueOnce(new Error('Simulated transient PG error #2'));

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, {
      betId: 'int-retry-recover',
      playerId: 'player-recover',
      currency: 'USD',
      stake: 10,
      winAmount: 25,
      settledAt: '2026-12-04T10:00:00.000Z',
    });

    await waitForCondition(async () => {
      const res = await pgPool.query<{ points: string }>(
        'SELECT points FROM player_scores WHERE player_id = $1',
        ['player-recover'],
      );
      return res.rows[0]?.points === '25.000000';
    });

    const dlqAfterRecover = await rmqChannel.checkQueue(TOURNAMENT_DLQ);
    expect(dlqAfterRecover.messageCount).toBe(0);
    expect(spy).toHaveBeenCalledTimes(3);

    spy.mockClear();

    // Case B: Persistent failure across initial attempt + 3 retries -> DLQ
    spy
      .mockRejectedValueOnce(new Error('Persistent PG failure #1'))
      .mockRejectedValueOnce(new Error('Persistent PG failure #2'))
      .mockRejectedValueOnce(new Error('Persistent PG failure #3'))
      .mockRejectedValueOnce(new Error('Persistent PG failure #4'));

    await publishMsg(rmqChannel, BET_SETTLED_ROUTING_KEY, {
      betId: 'int-retry-exhaust',
      playerId: 'player-exhaust',
      currency: 'USD',
      stake: 10,
      winAmount: 25,
      settledAt: '2026-12-04T10:00:00.000Z',
    });

    await waitForCondition(async () => {
      const dlq = await rmqChannel.checkQueue(TOURNAMENT_DLQ);
      return dlq.messageCount === 1;
    });

    expect(spy).toHaveBeenCalledTimes(4);
    spy.mockRestore();
  });

  it('serves GET /leaderboard across all 4 X-Player-Id cases and deterministic tie-breaking', async () => {
    const db = app.get(DatabaseService);
    const repo = app.get(BetsRepository);

    await db.withTransaction(async (client) => {
      for (let i = 1; i <= 130; i++) {
        const points = 131 - i;
        await repo.applySettled(client, {
          betId: `lb-bet-${i}`,
          playerId: `player-${String(i).padStart(3, '0')}`,
          currency: 'USD',
          stake: new Decimal(10),
          winAmount: new Decimal(points),
          fxRateUsed: new Decimal(1),
          pointsAwarded: new Decimal(points),
          settledAt: '2026-12-04T10:00:00.000Z',
        });
      }

      await repo.applySettled(client, {
        betId: 'tie-late',
        playerId: 'tie-alpha',
        currency: 'USD',
        stake: new Decimal(10),
        winAmount: new Decimal(500),
        fxRateUsed: new Decimal(1),
        pointsAwarded: new Decimal(500),
        settledAt: '2026-12-04T10:02:00.000Z',
      });
      await repo.applySettled(client, {
        betId: 'tie-early-b',
        playerId: 'tie-bravo',
        currency: 'USD',
        stake: new Decimal(10),
        winAmount: new Decimal(500),
        fxRateUsed: new Decimal(1),
        pointsAwarded: new Decimal(500),
        settledAt: '2026-12-04T10:01:00.000Z',
      });
      await repo.applySettled(client, {
        betId: 'tie-early-a',
        playerId: 'tie-aardvark',
        currency: 'USD',
        stake: new Decimal(10),
        winAmount: new Decimal(500),
        fxRateUsed: new Decimal(1),
        pointsAwarded: new Decimal(500),
        settledAt: '2026-12-04T10:01:00.000Z',
      });
    });

    const server = app.getHttpServer() as Parameters<typeof request>[0];

    const resNoHeader = await request(server).get('/leaderboard').expect(200);
    const bodyNoHeader = resNoHeader.body as LeaderboardResponse;
    expect(bodyNoHeader.top).toHaveLength(100);
    expect(bodyNoHeader.player).toBeNull();
    expect(bodyNoHeader.top[0]?.playerId).toBe('tie-aardvark');
    expect(bodyNoHeader.top[1]?.playerId).toBe('tie-bravo');
    expect(bodyNoHeader.top[2]?.playerId).toBe('tie-alpha');

    const resInTop = await request(server)
      .get('/leaderboard')
      .set('X-Player-Id', 'player-001')
      .expect(200);
    const bodyInTop = resInTop.body as LeaderboardResponse;
    expect(bodyInTop.player).toEqual({
      playerId: 'player-001',
      points: '130',
      rank: 4,
    });

    const resOutside = await request(server)
      .get('/leaderboard')
      .set('X-Player-Id', 'player-127')
      .expect(200);
    const bodyOutside = resOutside.body as LeaderboardResponse;
    expect(bodyOutside.player).toEqual({
      playerId: 'player-127',
      points: '4',
      rank: 130,
    });

    const resMissing = await request(server)
      .get('/leaderboard')
      .set('X-Player-Id', 'non-existent-player')
      .expect(200);
    const bodyMissing = resMissing.body as LeaderboardResponse;
    expect(bodyMissing.player).toEqual({
      playerId: 'non-existent-player',
      points: '0',
      rank: null,
    });
  });

  it('reports 200 on GET /health when healthy and 503 when RabbitMQ disconnects', async () => {
    const server = app.getHttpServer() as Parameters<typeof request>[0];

    const okRes = await request(server).get('/health').expect(200);
    expect(okRes.body).toEqual({
      status: 'ok',
      postgres: 'up',
      rabbitmq: 'up',
    });

    const rmqService = app.get(RabbitMqService);
    await rmqService.close();

    const degradedRes = await request(server).get('/health').expect(503);
    expect(degradedRes.body).toEqual({
      status: 'degraded',
      postgres: 'up',
      rabbitmq: 'down',
    });

    await rmqService.connect();
  });
});
