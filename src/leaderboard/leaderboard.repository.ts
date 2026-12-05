import { Injectable } from '@nestjs/common';
import { PoolClient } from 'pg';
import { formatDecimalCanonical } from '../common/decimal';

export interface LeaderboardTopEntry {
  rank: number;
  playerId: string;
  points: string;
  lastScoreAt: string;
}

export interface PlayerRankEntry {
  playerId: string;
  points: string;
  rank: number | null;
}

export interface LeaderboardResponse {
  top: LeaderboardTopEntry[];
  player: PlayerRankEntry | null;
}

interface PlayerScoreRow {
  player_id: string;
  points: string;
  last_score_at: Date | string;
}

@Injectable()
export class LeaderboardRepository {
  async getLeaderboard(client: PoolClient, playerId?: string): Promise<LeaderboardResponse> {
    const topResult = await client.query<PlayerScoreRow>(
      `SELECT player_id, points, last_score_at
       FROM player_scores
       ORDER BY points DESC, last_score_at ASC, player_id ASC
       LIMIT 100`,
    );

    const top: LeaderboardTopEntry[] = topResult.rows.map((row, index) => ({
      rank: index + 1,
      playerId: row.player_id,
      points: formatDecimalCanonical(row.points),
      lastScoreAt:
        row.last_score_at instanceof Date
          ? row.last_score_at.toISOString()
          : new Date(row.last_score_at).toISOString(),
    }));

    if (!playerId) {
      return { top, player: null };
    }

    const playerResult = await client.query<PlayerScoreRow>(
      `SELECT player_id, points, last_score_at
       FROM player_scores
       WHERE player_id = $1`,
      [playerId],
    );

    const playerRow = playerResult.rows[0];
    if (!playerRow) {
      return {
        top,
        player: {
          playerId,
          points: '0',
          rank: null,
        },
      };
    }

    const rankResult = await client.query<{ rank: number }>(
      `SELECT (COUNT(*) + 1)::int AS rank
       FROM player_scores
       WHERE points > $1
          OR (points = $1 AND (last_score_at < $2 OR (last_score_at = $2 AND player_id < $3)))`,
      [playerRow.points, playerRow.last_score_at, playerRow.player_id],
    );

    const rankRow = rankResult.rows[0];
    return {
      top,
      player: {
        playerId: playerRow.player_id,
        points: formatDecimalCanonical(playerRow.points),
        rank: rankRow ? rankRow.rank : 1,
      },
    };
  }
}
