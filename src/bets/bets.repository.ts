import { Injectable } from '@nestjs/common';
import { PoolClient } from 'pg';
import { Decimal, formatDbNumeric, formatDecimalCanonical } from '../common/decimal';

export interface BetSettledDbParams {
  betId: string;
  playerId: string;
  currency: string;
  stake: Decimal;
  winAmount: Decimal;
  fxRateUsed: Decimal;
  pointsAwarded: Decimal;
  settledAt: string;
}

export interface BetRollbackDbParams {
  betId: string;
  playerId: string;
  currency: string;
  stake: Decimal;
  winAmount: Decimal;
  settledAt: string;
}

export type SettledOutcome =
  | 'settled_awarded'
  | 'settled_zero_win'
  | 'duplicate_settled'
  | 'tombstone_ignored';

export type RollbackOutcome =
  | 'rolled_back'
  | 'tombstone_created'
  | 'duplicate_rollback';

export interface SettledResult {
  outcome: SettledOutcome;
  pointsAwarded: string;
}

export interface RollbackResult {
  outcome: RollbackOutcome;
  pointsDeducted: string;
}

interface BetRow {
  bet_id: string;
  player_id: string;
  status: 'SETTLED' | 'ROLLED_BACK';
  points_awarded: string;
}

@Injectable()
export class BetsRepository {
  async applySettled(client: PoolClient, params: BetSettledDbParams): Promise<SettledResult> {
    const formattedPoints = formatDbNumeric(params.pointsAwarded);

    const insertResult = await client.query<BetRow>(
      `INSERT INTO bets (
        bet_id, player_id, currency, stake, win_amount,
        fx_rate_used, points_awarded, status, settled_at
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, 'SETTLED', $8)
      ON CONFLICT (bet_id) DO NOTHING
      RETURNING bet_id, player_id, status, points_awarded`,
      [
        params.betId,
        params.playerId,
        params.currency,
        formatDbNumeric(params.stake),
        formatDbNumeric(params.winAmount),
        formatDbNumeric(params.fxRateUsed),
        formattedPoints,
        params.settledAt,
      ],
    );

    if (insertResult.rowCount === 0) {
      const existing = await this.lockExistingBet(client, params.betId);

      if (existing.status === 'ROLLED_BACK') {
        return { outcome: 'tombstone_ignored', pointsAwarded: '0' };
      }

      return {
        outcome: 'duplicate_settled',
        pointsAwarded: formatDecimalCanonical(existing.points_awarded),
      };
    }

    if (params.pointsAwarded.gt(0)) {
      await client.query(
        `INSERT INTO player_scores (player_id, points, last_score_at)
         VALUES ($1, $2, $3)
         ON CONFLICT (player_id) DO UPDATE
         SET points = player_scores.points + EXCLUDED.points,
             last_score_at = GREATEST(player_scores.last_score_at, EXCLUDED.last_score_at),
             updated_at = NOW()`,
        [params.playerId, formattedPoints, params.settledAt],
      );

      return {
        outcome: 'settled_awarded',
        pointsAwarded: formatDecimalCanonical(params.pointsAwarded),
      };
    }

    return {
      outcome: 'settled_zero_win',
      pointsAwarded: '0',
    };
  }

  async applyRollback(client: PoolClient, params: BetRollbackDbParams): Promise<RollbackResult> {
    const insertResult = await client.query<{ bet_id: string }>(
      `INSERT INTO bets (
        bet_id, player_id, currency, stake, win_amount,
        fx_rate_used, points_awarded, status, settled_at
      )
      VALUES ($1, $2, $3, $4, $5, '0.000000', '0.000000', 'ROLLED_BACK', $6)
      ON CONFLICT (bet_id) DO NOTHING
      RETURNING bet_id`,
      [
        params.betId,
        params.playerId,
        params.currency,
        formatDbNumeric(params.stake),
        formatDbNumeric(params.winAmount),
        params.settledAt,
      ],
    );

    if (insertResult.rowCount === 1) {
      return {
        outcome: 'tombstone_created',
        pointsDeducted: '0',
      };
    }

    const existing = await this.lockExistingBet(client, params.betId);

    if (existing.status === 'ROLLED_BACK') {
      return {
        outcome: 'duplicate_rollback',
        pointsDeducted: '0',
      };
    }

    await client.query(
      `UPDATE bets
       SET status = 'ROLLED_BACK', updated_at = NOW()
       WHERE bet_id = $1`,
      [params.betId],
    );

    const awarded = new Decimal(existing.points_awarded);
    if (awarded.gt(0)) {
      const scoreUpdate = await client.query<{ points: string }>(
        `UPDATE player_scores
         SET points = points - $2, updated_at = NOW()
         WHERE player_id = $1
         RETURNING points`,
        [existing.player_id, formatDbNumeric(awarded)],
      );

      const updatedRow = scoreUpdate.rows[0];
      if (updatedRow && new Decimal(updatedRow.points).isZero()) {
        await client.query(
          `DELETE FROM player_scores
           WHERE player_id = $1 AND points = 0`,
          [existing.player_id],
        );
      }
    }

    return {
      outcome: 'rolled_back',
      pointsDeducted: formatDecimalCanonical(awarded),
    };
  }

  private async lockExistingBet(client: PoolClient, betId: string): Promise<BetRow> {
    const existingResult = await client.query<BetRow>(
      `SELECT bet_id, player_id, status, points_awarded
       FROM bets
       WHERE bet_id = $1
       FOR UPDATE`,
      [betId],
    );

    const existing = existingResult.rows[0];
    if (!existing) {
      throw new Error(`Expected existing bet row for ${betId} after conflict`);
    }
    return existing;
  }
}
