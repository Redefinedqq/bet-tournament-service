import { Controller, Get, Headers } from '@nestjs/common';
import { LeaderboardResponse } from './leaderboard.repository';
import { LeaderboardService } from './leaderboard.service';

@Controller('leaderboard')
export class LeaderboardController {
  constructor(private readonly leaderboardService: LeaderboardService) {}

  @Get()
  async getLeaderboard(
    @Headers('x-player-id') rawPlayerId?: string | string[],
  ): Promise<LeaderboardResponse> {
    const candidate = Array.isArray(rawPlayerId) ? rawPlayerId[0] : rawPlayerId;
    const trimmed = candidate?.trim();
    const playerId = trimmed && trimmed.length > 0 ? trimmed : undefined;
    return this.leaderboardService.getLeaderboard(playerId);
  }
}
