import { Injectable, LoggerService } from '@nestjs/common';

export type LogLevel = 'info' | 'error' | 'warn' | 'debug' | 'verbose';

export interface StructuredLogFields {
  event?: string;
  betId?: string;
  playerId?: string;
  currency?: string;
  points?: string;
  retryCount?: number;
  routingKey?: string;
  error?: string;
  [key: string]: unknown;
}

@Injectable()
export class JsonLoggerService implements LoggerService {
  private readonly serviceName = 'bet-tournament-service';

  log(message: unknown, context?: string): void {
    this.emit('info', message, context);
  }

  error(message: unknown, trace?: string, context?: string): void {
    this.emit('error', message, context, trace ? { trace } : undefined);
  }

  warn(message: unknown, context?: string): void {
    this.emit('warn', message, context);
  }

  debug(message: unknown, context?: string): void {
    this.emit('debug', message, context);
  }

  verbose(message: unknown, context?: string): void {
    this.emit('verbose', message, context);
  }

  logEvent(
    level: LogLevel,
    message: string,
    fields: StructuredLogFields = {},
    context = 'BetTournament',
  ): void {
    this.emit(level, message, context, fields);
  }

  private emit(
    level: LogLevel,
    message: unknown,
    context?: string,
    fields?: StructuredLogFields,
  ): void {
    const entry: Record<string, unknown> = {
      timestamp: new Date().toISOString(),
      level,
      service: this.serviceName,
      context: context ?? 'Application',
      message: typeof message === 'string' ? message : JSON.stringify(message),
      ...fields,
    };

    const line = JSON.stringify(entry);
    if (level === 'error') {
      process.stderr.write(`${line}\n`);
    } else {
      process.stdout.write(`${line}\n`);
    }
  }
}
