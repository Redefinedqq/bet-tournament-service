import { Injectable } from '@nestjs/common';
import { Decimal } from '../common/decimal';
import { AppConfigService } from '../config/config.service';
import { DatabaseService } from '../database/database.service';
import { JsonLoggerService } from '../common/logger/json-logger.service';
import { BetEventPayload, PoisonPillError } from './bet-event.schema';
import { BetsRepository, RollbackResult, SettledResult } from './bets.repository';
import { calculatePoints } from './points-calculator';

@Injectable()
export class BetsService {
  constructor(
    private readonly config: AppConfigService,
    private readonly database: DatabaseService,
    private readonly betsRepository: BetsRepository,
    private readonly logger: JsonLoggerService,
  ) {}

  async processBetSettled(payload: BetEventPayload): Promise<SettledResult> {
    const fxRate = this.requireFxRate(payload.currency);

    const pointsAwarded = calculatePoints(payload.winAmount, fxRate);

    const result = await this.database.withTransaction((client) =>
      this.betsRepository.applySettled(client, {
        betId: payload.betId,
        playerId: payload.playerId,
        currency: payload.currency,
        stake: payload.stake,
        winAmount: payload.winAmount,
        fxRateUsed: fxRate,
        pointsAwarded,
        settledAt: payload.settledAt,
      }),
    );

    this.logger.logEvent(
      'info',
      `Processed bet.settled (${result.outcome})`,
      {
        event: 'bet.settled',
        betId: payload.betId,
        playerId: payload.playerId,
        currency: payload.currency,
        points: result.pointsAwarded,
        outcome: result.outcome,
      },
      'BetsService',
    );

    return result;
  }

  async processBetRollback(payload: BetEventPayload): Promise<RollbackResult> {
    this.requireFxRate(payload.currency);

    const result = await this.database.withTransaction((client) =>
      this.betsRepository.applyRollback(client, {
        betId: payload.betId,
        playerId: payload.playerId,
        currency: payload.currency,
        stake: payload.stake,
        winAmount: payload.winAmount,
        settledAt: payload.settledAt,
      }),
    );

    this.logger.logEvent(
      'info',
      `Processed bet.rollback (${result.outcome})`,
      {
        event: 'bet.rollback',
        betId: payload.betId,
        playerId: payload.playerId,
        currency: payload.currency,
        points: result.pointsDeducted,
        outcome: result.outcome,
      },
      'BetsService',
    );

    return result;
  }

  private requireFxRate(currency: string): Decimal {
    const fxRate = this.config.getFxRate(currency);
    if (!fxRate) {
      throw new PoisonPillError(`Unsupported currency: ${currency}`);
    }
    return fxRate;
  }
}
