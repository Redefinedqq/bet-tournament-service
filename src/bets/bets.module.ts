import { Module } from '@nestjs/common';
import { BetsRepository } from './bets.repository';
import { BetsService } from './bets.service';

@Module({
  providers: [BetsRepository, BetsService],
  exports: [BetsService],
})
export class BetsModule {}
