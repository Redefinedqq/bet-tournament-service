import * as path from 'node:path';
import { Injectable, OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { Pool, PoolClient, QueryResult, QueryResultRow } from 'pg';
import { AppConfigService } from '../config/config.service';
import { JsonLoggerService } from '../common/logger/json-logger.service';
import { runMigrations } from './migration-runner';

@Injectable()
export class DatabaseService implements OnModuleInit, OnApplicationShutdown {
  private readonly pool: Pool;
  private closed = false;

  constructor(
    private readonly config: AppConfigService,
    private readonly logger: JsonLoggerService,
  ) {
    this.pool = new Pool({
      connectionString: this.config.databaseUrl,
      max: this.config.pgPoolMax,
      idleTimeoutMillis: this.config.pgIdleTimeoutMs,
      connectionTimeoutMillis: this.config.pgConnectionTimeoutMs,
    });

    this.pool.on('error', (err) => {
      this.logger.logEvent(
        'error',
        'Unexpected PostgreSQL idle client error',
        { event: 'db.pool.error', error: err.message },
        'DatabaseService',
      );
    });
  }

  async onModuleInit(): Promise<void> {
    const migrationsDir = path.resolve(process.cwd(), 'migrations');
    await runMigrations(this.pool, migrationsDir, this.logger);
    this.logger.logEvent(
      'info',
      'PostgreSQL pool initialized and migrations verified',
      { event: 'db.ready' },
      'DatabaseService',
    );
  }

  async onApplicationShutdown(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      await this.pool.end();
      this.logger.logEvent(
        'info',
        'PostgreSQL pool closed cleanly',
        { event: 'db.closed' },
        'DatabaseService',
      );
    }
  }

  async query<T extends QueryResultRow = QueryResultRow>(
    text: string,
    params: unknown[] = [],
  ): Promise<QueryResult<T>> {
    return this.pool.query<T>(text, params);
  }

  async withTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    return this.runInTransaction('BEGIN', fn);
  }

  async withReadOnlyTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    return this.runInTransaction('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY', fn);
  }

  private async runInTransaction<T>(
    beginSql: string,
    fn: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query(beginSql);
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (error: unknown) {
      try {
        await client.query('ROLLBACK');
      } catch {
        // Ignore rollback error if connection already severed
      }
      throw error;
    } finally {
      client.release();
    }
  }

  async ping(): Promise<boolean> {
    try {
      await this.pool.query('SELECT 1');
      return true;
    } catch {
      return false;
    }
  }
}
