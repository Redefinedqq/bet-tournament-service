import { Module } from '@nestjs/common';
import { BetsModule } from './bets/bets.module';
import { AppConfigModule } from './config/config.module';
import { DatabaseModule } from './database/database.module';
import { HealthModule } from './health/health.module';
import { LeaderboardModule } from './leaderboard/leaderboard.module';
import { MessagingModule } from './messaging/messaging.module';

@Module({
  imports: [
    AppConfigModule,
    DatabaseModule,
    BetsModule,
    MessagingModule,
    LeaderboardModule,
    HealthModule,
  ],
})
export class AppModule {}
