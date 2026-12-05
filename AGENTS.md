# Engineering Rules & AI Workflow

## Workflow
- **Human**: Owns architecture, invariants, PostgreSQL schema/lock ordering, retry/DLQ semantics, and final diff review.
- **AI Agent**: Scaffolds NestJS modules, strict TS types, tests for edge cases, and doc sync.

## Guardrails
- **TypeScript**: `strict: true`, `noImplicitAny: true`, `noUncheckedIndexedAccess: true`; zero `any` or `no-unsafe-*`.
- **Math**: `decimal.js` (`src/common/decimal.ts`) + `NUMERIC(20, 6)`; no JS `number` math for money, FX, or points.
- **DB**: Raw `pg` + SQL migrations only (no ORM). Always lock `bets` before `player_scores`.
- **RMQ**: Raw `amqplib` (`ConfirmChannel`), manual `ack`/`nack`, `PoisonPillError` vs transient error, `x-death` retry tracking.
- **Validation**: `zod` for env config and RMQ payloads; no duplicated tx/locking/validation helpers.

## Verification
```bash
npm run typecheck && npm run lint && npm run build && npm run test:unit
docker compose stop app && npm run test:integration && docker compose start app
npm run producer
```
