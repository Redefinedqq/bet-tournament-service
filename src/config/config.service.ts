import { Injectable } from '@nestjs/common';
import { Decimal } from '../common/decimal';
import { AppEnvConfig, parseEnvConfig } from './env.schema';

@Injectable()
export class AppConfigService {
  private readonly config: AppEnvConfig;

  constructor(rawEnv: Record<string, string | undefined> = process.env) {
    this.config = parseEnvConfig(rawEnv);
  }

  get nodeEnv(): AppEnvConfig['NODE_ENV'] {
    return this.config.NODE_ENV;
  }

  get port(): number {
    return this.config.PORT;
  }

  get databaseUrl(): string {
    return this.config.DATABASE_URL;
  }

  get pgPoolMax(): number {
    return this.config.PG_POOL_MAX;
  }

  get pgIdleTimeoutMs(): number {
    return this.config.PG_IDLE_TIMEOUT_MS;
  }

  get pgConnectionTimeoutMs(): number {
    return this.config.PG_CONNECTION_TIMEOUT_MS;
  }

  get rabbitmqUrl(): string {
    return this.config.RABBITMQ_URL;
  }

  get rmqPrefetch(): number {
    return this.config.RMQ_PREFETCH;
  }

  get retryDelayMs(): number {
    return this.config.RETRY_DELAY_MS;
  }

  get maxRetries(): number {
    return this.config.MAX_RETRIES;
  }

  get fxRates(): ReadonlyMap<string, Decimal> {
    return this.config.FX_RATES_JSON;
  }

  getFxRate(currency: string): Decimal | undefined {
    return this.config.FX_RATES_JSON.get(currency);
  }
}
