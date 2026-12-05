import * as amqplib from 'amqplib';
import { ConfirmChannel } from 'amqplib';
import {
  BET_ROLLBACK_ROUTING_KEY,
  BET_SETTLED_ROUTING_KEY,
  BETS_EXCHANGE,
  TOURNAMENT_DLQ,
  TOURNAMENT_QUEUE,
} from '../src/messaging/rabbitmq.topology';

interface LeaderboardTopEntry {
  rank: number;
  playerId: string;
  points: string;
  lastScoreAt: string;
}

interface PlayerRankEntry {
  playerId: string;
  points: string;
  rank: number | null;
}

interface LeaderboardResponse {
  top: LeaderboardTopEntry[];
  player: PlayerRankEntry | null;
}

function assertCondition(condition: boolean, message: string): asserts condition {
  if (!condition) {
    throw new Error(`Assertion failed: ${message}`);
  }
}

async function publishEvent(
  channel: ConfirmChannel,
  routingKey: string,
  body: Buffer,
): Promise<void> {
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

async function publishJson(
  channel: ConfirmChannel,
  routingKey: string,
  payload: Record<string, unknown>,
): Promise<void> {
  await publishEvent(channel, routingKey, Buffer.from(JSON.stringify(payload), 'utf8'));
}

async function fetchLeaderboard(apiUrl: string, playerId?: string): Promise<LeaderboardResponse> {
  const headers: Record<string, string> = {};
  if (playerId) {
    headers['X-Player-Id'] = playerId;
  }
  const response = await fetch(`${apiUrl}/leaderboard`, { headers });
  assertCondition(response.ok, `GET /leaderboard returned HTTP ${response.status}`);
  return (await response.json()) as LeaderboardResponse;
}

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForQueueDrain(
  channel: ConfirmChannel,
  mgmtUrl: string,
  timeoutMs = 20000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    try {
      const encodedQueue = encodeURIComponent(TOURNAMENT_QUEUE);
      const parsed = new URL(mgmtUrl);
      const auth = Buffer.from(
        `${decodeURIComponent(parsed.username || 'guest')}:${decodeURIComponent(parsed.password || 'guest')}`,
      ).toString('base64');
      const baseOrigin = `${parsed.protocol}//${parsed.host}`;

      const res = await fetch(`${baseOrigin}/api/queues/%2F/${encodedQueue}`, {
        headers: { Authorization: `Basic ${auth}` },
      });

      if (res.ok) {
        const data = (await res.json()) as {
          messages_ready?: number;
          messages_unacknowledged?: number;
        };
        if ((data.messages_ready ?? 0) === 0 && (data.messages_unacknowledged ?? 0) === 0) {
          return;
        }
      }
    } catch {
      const qInfo = await channel.checkQueue(TOURNAMENT_QUEUE);
      if (qInfo.messageCount === 0) {
        await sleep(500);
        return;
      }
    }
    await sleep(250);
  }

  throw new Error(`Timed out waiting for ${TOURNAMENT_QUEUE} to drain`);
}

async function run(): Promise<void> {
  const rabbitmqUrl = process.env['RABBITMQ_URL'] ?? 'amqp://guest:guest@localhost:5672';
  const mgmtUrl = process.env['RABBITMQ_MANAGEMENT_URL'] ?? 'http://guest:guest@localhost:15672';
  const apiUrl = process.env['API_URL'] ?? 'http://localhost:3000';

  const healthRes = await fetch(`${apiUrl}/health`);
  assertCondition(healthRes.ok, `Service /health check failed with status ${healthRes.status}`);

  const connection = await amqplib.connect(rabbitmqUrl);
  const channel = await connection.createConfirmChannel();

  try {
    const initialDlq = await channel.checkQueue(TOURNAMENT_DLQ);
    const initialDlqCount = initialDlq.messageCount;

    const runPrefix = `run-${Date.now().toString(36)}`;
    const baseTime = Date.now();
    const iso = (offsetMs: number): string => new Date(baseTime + offsetMs).toISOString();

    // 1. Multi-currency winning bets (USD, EUR, GBP, UAH)
    const mcPlayer = `${runPrefix}-mc`;
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-mc-usd`,
      playerId: mcPlayer,
      currency: 'USD',
      stake: 5,
      winAmount: 10, // 10 * 1 = 10
      settledAt: iso(10),
    });
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-mc-eur`,
      playerId: mcPlayer,
      currency: 'EUR',
      stake: 5,
      winAmount: 10, // 10 * 1.08 = 10.8
      settledAt: iso(20),
    });
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-mc-gbp`,
      playerId: mcPlayer,
      currency: 'GBP',
      stake: 5,
      winAmount: 10, // 10 * 1.27 = 12.7
      settledAt: iso(30),
    });
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-mc-uah`,
      playerId: mcPlayer,
      currency: 'UAH',
      stake: 50,
      winAmount: 100, // 100 * 0.024 = 2.4 -> total = 35.9
      settledAt: iso(40),
    });

    // 2. Losing bet (winAmount: 0)
    const zeroPlayer = `${runPrefix}-zero`;
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-zero-bet`,
      playerId: zeroPlayer,
      currency: 'USD',
      stake: 25,
      winAmount: 0,
      settledAt: iso(50),
    });

    // 3. Duplicate bet.settled (idempotency)
    const dupPlayer = `${runPrefix}-dup`;
    const dupBet = {
      betId: `${runPrefix}-dup-bet`,
      playerId: dupPlayer,
      currency: 'USD',
      stake: 10,
      winAmount: 42.5,
      settledAt: iso(60),
    };
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, dupBet);
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, dupBet);

    // 4. bet.settled -> bet.rollback -> duplicate bet.rollback
    const rbPlayer = `${runPrefix}-rb`;
    const rbBet = {
      betId: `${runPrefix}-rb-bet`,
      playerId: rbPlayer,
      currency: 'EUR',
      stake: 10,
      winAmount: 100,
      settledAt: iso(70),
    };
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, rbBet);
    await waitForQueueDrain(channel, mgmtUrl);
    await publishJson(channel, BET_ROLLBACK_ROUTING_KEY, rbBet);
    await publishJson(channel, BET_ROLLBACK_ROUTING_KEY, rbBet);

    // 5. Out-of-order: bet.rollback BEFORE bet.settled
    const oooPlayer = `${runPrefix}-ooo`;
    const oooBet = {
      betId: `${runPrefix}-ooo-bet`,
      playerId: oooPlayer,
      currency: 'GBP',
      stake: 20,
      winAmount: 50,
      settledAt: iso(80),
    };
    await publishJson(channel, BET_ROLLBACK_ROUTING_KEY, oooBet);
    await waitForQueueDrain(channel, mgmtUrl);
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, oooBet);

    // 6. Concurrent batch of parallel bets for one player
    const batchPlayer = `${runPrefix}-batch`;
    await Promise.all(
      Array.from({ length: 10 }, (_, idx) =>
        publishJson(channel, BET_SETTLED_ROUTING_KEY, {
          betId: `${runPrefix}-batch-${idx}`,
          playerId: batchPlayer,
          currency: 'USD',
          stake: 2,
          winAmount: 5, // 10 * 5 = 50
          settledAt: iso(100 + idx),
        }),
      ),
    );

    // 7. Invalid JSON & unknown currency -> DLQ without crashing consumer
    await publishEvent(
      channel,
      BET_SETTLED_ROUTING_KEY,
      Buffer.from('{invalid-json-payload', 'utf8'),
    );
    await publishJson(channel, BET_SETTLED_ROUTING_KEY, {
      betId: `${runPrefix}-unknown-ccy`,
      playerId: `${runPrefix}-unknown-player`,
      currency: 'XYZ',
      stake: 10,
      winAmount: 100,
      settledAt: iso(200),
    });

    // 8. 130 unique players for Top-100 cutoff & out-of-top-100 rank check
    await Promise.all(
      Array.from({ length: 130 }, (_, idx) => {
        const rankNum = idx + 1;
        const points = (131 - rankNum) * 100;
        return publishJson(channel, BET_SETTLED_ROUTING_KEY, {
          betId: `${runPrefix}-lb-${rankNum}`,
          playerId: `${runPrefix}-p-${String(rankNum).padStart(3, '0')}`,
          currency: 'USD',
          stake: 10,
          winAmount: points,
          settledAt: iso(300 + idx),
        });
      }),
    );

    await waitForQueueDrain(channel, mgmtUrl);
    await sleep(300);

    const mcRes = await fetchLeaderboard(apiUrl, mcPlayer);
    assertCondition(
      mcRes.player?.points === '35.9',
      `Scenario 1 failed: expected mcPlayer points=35.9, got ${mcRes.player?.points}`,
    );

    const zeroRes = await fetchLeaderboard(apiUrl, zeroPlayer);
    assertCondition(
      zeroRes.player?.points === '0' && zeroRes.player.rank === null,
      `Scenario 2 failed: expected zeroPlayer {points:"0",rank:null}, got ${JSON.stringify(zeroRes.player)}`,
    );

    const dupRes = await fetchLeaderboard(apiUrl, dupPlayer);
    assertCondition(
      dupRes.player?.points === '42.5',
      `Scenario 3 failed: expected dupPlayer points=42.5, got ${dupRes.player?.points}`,
    );

    const rbRes = await fetchLeaderboard(apiUrl, rbPlayer);
    assertCondition(
      rbRes.player?.points === '0' && rbRes.player.rank === null,
      `Scenario 4 failed: expected rbPlayer {points:"0",rank:null}, got ${JSON.stringify(rbRes.player)}`,
    );

    const oooRes = await fetchLeaderboard(apiUrl, oooPlayer);
    assertCondition(
      oooRes.player?.points === '0' && oooRes.player.rank === null,
      `Scenario 5 failed: expected oooPlayer {points:"0",rank:null}, got ${JSON.stringify(oooRes.player)}`,
    );

    const batchRes = await fetchLeaderboard(apiUrl, batchPlayer);
    assertCondition(
      batchRes.player?.points === '50',
      `Scenario 6 failed: expected batchPlayer points=50, got ${batchRes.player?.points}`,
    );

    const finalDlq = await channel.checkQueue(TOURNAMENT_DLQ);
    assertCondition(
      finalDlq.messageCount >= initialDlqCount + 2,
      `Scenario 7 failed: expected DLQ count >= ${initialDlqCount + 2}, got ${finalDlq.messageCount}`,
    );

    const outsideTop100Player = `${runPrefix}-p-127`;
    const lbRes = await fetchLeaderboard(apiUrl, outsideTop100Player);
    assertCondition(
      lbRes.top.length === 100,
      `Scenario 8 failed: expected top.length=100, got ${lbRes.top.length}`,
    );
    assertCondition(
      lbRes.player !== null && lbRes.player.rank !== null && lbRes.player.rank >= 127,
      `Scenario 8 failed: expected ${outsideTop100Player} rank >= 127, got ${JSON.stringify(lbRes.player)}`,
    );

    process.stdout.write(
      JSON.stringify(
        {
          status: 'ALL_SCENARIOS_PASSED',
          runPrefix,
          scenarios: {
            multiCurrencyPoints: mcRes.player.points,
            losingBet: zeroRes.player,
            duplicateSettledPoints: dupRes.player.points,
            settledThenRollback: rbRes.player,
            outOfOrderRollback: oooRes.player,
            concurrentBatchPoints: batchRes.player.points,
            dlqAdded: finalDlq.messageCount - initialDlqCount,
            topCount: lbRes.top.length,
            outsideTop100Player: lbRes.player,
          },
        },
        null,
        2,
      ) + '\n',
    );
  } finally {
    await channel.close();
    await connection.close();
  }
}

run().catch((err: unknown) => {
  const message = err instanceof Error ? err.stack ?? err.message : String(err);
  process.stderr.write(`Producer verification failed: ${message}\n`);
  process.exit(1);
});
