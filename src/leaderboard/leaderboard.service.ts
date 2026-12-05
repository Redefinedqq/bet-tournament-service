import { Injectable } from '@nestjs/common';
import { DatabaseService } from '../database/database.service';
import { LeaderboardRepository, LeaderboardResponse } from './leaderboard.repository';

@Injectable()
export class LeaderboardService {
  constructor(
    private readonly database: DatabaseService,
    private readonly repository: LeaderboardRepository,
  ) {}

  async getLeaderboard(playerId?: string): Promise<LeaderboardResponse> {
    return this.database.withReadOnlyTransaction((client) =>
      this.repository.getLeaderboard(client, playerId),
    );
  }
}
