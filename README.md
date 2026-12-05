# Bet Tournament Service

Event-driven bet tournament leaderboard service built with NestJS, TypeScript (strict), PostgreSQL (`pg`), and RabbitMQ (`amqplib`). Awards `1 point = 1 USD` from `bet.settled` events using `decimal.js` (`ROUND_HALF_UP`, scale `6`), handles `bet.rollback` (including out-of-order and duplicates), and serves Top-100 + `X-Player-Id` rank via HTTP.

For architectural rationale and workflow rules, see [DECISIONS.md](./DECISIONS.md) and [AGENTS.md](./AGENTS.md).

## Data Flow

`bets.events (RMQ topic)` -> `tournament.bets.queue` -> `BetConsumerService (Zod + ack/retry/DLQ)` -> `PostgreSQL tx (bets -> player_scores)` -> `GET /leaderboard (REPEATABLE READ)`

## Quick Start

```bash
cp .env.example .env
docker compose up -d --build
curl http://localhost:3000/health
npm install && npm run producer # Publishes 8 E2E scenarios and asserts results
curl -H "X-Player-Id: player-127" http://localhost:3000/leaderboard
```

## Contracts

### RabbitMQ (`bets.events`, topic, durable)

Routing keys: `bet.settled`, `bet.rollback`.

```json
{
  "betId": "bet-123",
  "playerId": "player-001",
  "currency": "EUR",
  "stake": 10,
  "winAmount": 100,
  "settledAt": "2026-12-04T12:00:00.000Z"
}
```

### HTTP API

- `GET /leaderboard` (optional header `X-Player-Id: <playerId>`): returns `{ "top": [...], "player": ... }` (Top 100 ordered by `points DESC, last_score_at ASC, player_id ASC`).
  - Missing/blank header -> `"player": null`.
  - Player with `0` points or absent -> `200`, `"player": { "playerId": "...", "points": "0", "rank": null }`.
- `GET /health`: `200` `{ "status": "ok", "postgres": "up", "rabbitmq": "up" }` or `503` `{ "status": "degraded", ... }`.

Key env vars (defaults in [.env.example](./.env.example)): `PORT`, `DATABASE_URL`, `RABBITMQ_URL`, `RMQ_PREFETCH`, `RETRY_DELAY_MS`, `MAX_RETRIES`, `FX_RATES_JSON`.

## Tests

```bash
npm run typecheck
npm run lint
npm run build
npm run test:unit
```

Integration tests (`test:integration`) run an in-process NestJS consumer against `tournament.bets.queue`. Stop the Docker `app` container first so it does not compete for queue messages:

```bash
docker compose stop app
npm run test:integration
docker compose start app
```
