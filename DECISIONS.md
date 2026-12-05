# Decisions

## Part 1: Approach

1. **Risk analysis before code**: Mapped failure modes first (duplicate deliveries, out-of-order rollbacks, circular-wait deadlocks, float drift, poison-pill messages) and locked down the PostgreSQL schema, lock order (`bets` -> `player_scores`), and RabbitMQ topology.
2. **Agent guardrails (`AGENTS.md`)**: Before scaffolding, defined strict constraints (no ORM, no `any`, raw `pg`/`amqplib`, `decimal.js`, explicit error classification) so the AI agent could not introduce hidden framework magic.
3. **Agent-assisted scaffolding**: Used the agent to accelerate boilerplate — NestJS module wiring, Zod schemas, Docker setup, and test skeletons — while keeping business invariants fixed.
4. **Manual critical-path review**: Audited and refined every concurrency-sensitive path by hand: `ON CONFLICT` + `FOR UPDATE` settlement/rollback SQL, `tombstone` handling, `REPEATABLE READ READ ONLY` leaderboard snapshot, `ConfirmChannel` retry routing, and `SIGTERM` draining.
5. **Live verification**: Verified behavior against real PostgreSQL and RabbitMQ containers via unit tests, integration tests, and end-to-end edge-case runs (`scripts/producer.ts`).

## Part 2: Key Decisions

### 1. Raw `pg` Pool + SQL Migrations vs ORM
- **Choice**: Direct `pg` pool (`DatabaseService`) and SQL files in `migrations/` tracked under `pg_advisory_lock`.
- **Why**: Settlement and rollback rely on `ON CONFLICT DO NOTHING`, `SELECT ... FOR UPDATE`, `GREATEST`, and `REPEATABLE READ READ ONLY`; ORMs push these into raw SQL anyway.
- **Trade-off**: Manual SQL migrations and row interfaces (`BetRow`, `PlayerScoreRow`), which is acceptable for a 2-table service.

### 2. Raw `amqplib` ConfirmChannel vs `@nestjs/microservices`
- **Choice**: Direct `amqplib` (`RabbitMqService`, `BetConsumerService`) with manual `ack`/`nack` and `ConfirmChannel`.
- **Why**: NestJS RMQ transport hides `x-death` headers, publisher confirms on retry republishing, and controlled `inFlight` draining in `OnModuleDestroy`.
- **Trade-off**: More channel setup code in exchange for deterministic retry/DLQ routing.

### 3. `decimal.js` + `NUMERIC(20, 6)` vs JS `number`
- **Choice**: All FX math uses `decimal.js` (`ROUND_HALF_UP`, scale `6`), stored as `NUMERIC(20, 6)` and returned as canonical strings.
- **Why**: Binary floats (`0.1 + 0.2`) introduce drift across aggregations and partial rollbacks; integer cents break on arbitrary FX rates (`0.024`, `0.029`).
- **Trade-off**: Negligible string/Decimal allocation overhead per event.

### 4. Gross `winAmount` vs Net Profit (`winAmount - stake`)
- **Choice**: Score `1 point = 1 USD` on gross `winAmount` (`calculatePoints` in `src/bets/points-calculator.ts`); `winAmount = 0` logs the bet in `bets` without inserting a zero row in `player_scores`.
- **Why**: Matches "1 point per 1 USD of a winning bet" and avoids polluting the leaderboard index with non-scoring bets.
- **Trade-off**: If net-profit scoring is required later, only `calculatePoints` changes.

### 5. Idempotency, Lock Order & Out-of-Order `bet.rollback`
- **Choice**: Every write locks `bets(bet_id)` before `player_scores(player_id)`. `bet.settled` uses `INSERT ... ON CONFLICT DO NOTHING` + `FOR UPDATE`; `bet.rollback` inserts a `ROLLED_BACK` tombstone (`points_awarded = 0`) if unseen or deducts stored `bets.points_awarded` if already settled, deleting `player_scores` rows that hit `0`.
- **Why**: Eliminates circular-wait deadlocks, blocks late `bet.settled` after an early rollback, and prevents FX-config changes from corrupting rollback deductions.
- **Trade-off**: Tombstones stay in `bets` permanently as an audit/idempotency log.

### 6. RabbitMQ Topology (`bets.events` + TTL/DLX + Shutdown Order)
- **Choice**: Topic exchange `bets.events` (`bet.settled`, `bet.rollback`) -> `tournament.bets.queue`. `PoisonPillError` (bad JSON, Zod failure, unknown currency/routing key) nacks immediately to `bets.dlx`; transient DB errors republish to `bets.retry` (`x-message-ttl`) up to `MAX_RETRIES` via `x-death`. `OnModuleDestroy` drains `inFlight` messages before `OnApplicationShutdown` closes pools.
- **Why**: Keeps bad payloads from stalling valid bets while surviving temporary Postgres blips without in-process `setTimeout` state loss.
- **Trade-off**: Requires monitoring `tournament.bets.dlq` depth in production.

### 7. PostgreSQL Snapshot vs Redis `ZSET` for Leaderboard
- **Choice**: Query Top 100 and `X-Player-Id` rank directly in Postgres inside a `REPEATABLE READ READ ONLY` transaction using `idx_player_scores_leaderboard` (`points DESC, last_score_at ASC, player_id ASC`).
- **Why**: Keeps `bets` and `player_scores` strictly consistent across rollbacks without dual-write drift between Postgres and Redis.
- **Trade-off**: Out-of-top-100 rank uses an `O(N)` `COUNT(*)` range scan; above ~100k+ active players or sub-ms read SLAs, move read projections to Redis `ZSET` via a transactional outbox.

### 8. MVP Scope & Production Roadmap
- **RMQ disconnect**: `RabbitMqService` marks `connected = false` so `GET /health` returns `503` and the container orchestrator restarts the pod cleanly instead of maintaining complex consumer self-heal state.
- **Single tournament & static FX**: Adding multi-tournament support needs a `tournament_id` column on both tables; dynamic FX only needs a rate provider while stored `fx_rate_used` keeps rollbacks safe.
- **Scaling hot players & DLQ**: Per-player hot-row contention under heavy bursts is solved by sharding on `playerId` (Consistent Hash Exchange or Kafka); DLQ needs alerting + operator replay.
