import { promises as fs } from 'node:fs';
import * as path from 'node:path';
import { Pool } from 'pg';
import { JsonLoggerService } from '../common/logger/json-logger.service';

const MIGRATION_LOCK_KEY = 741852963;

export async function runMigrations(
  pool: Pool,
  migrationsDir: string,
  logger: JsonLoggerService,
): Promise<string[]> {
  const client = await pool.connect();
  const appliedNow: string[] = [];

  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);

    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);

    const entries = await fs.readdir(migrationsDir, { withFileTypes: true });
    const sqlFiles = entries
      .filter((entry) => entry.isFile() && entry.name.endsWith('.sql'))
      .map((entry) => entry.name)
      .sort((a, b) => a.localeCompare(b));

    const existingResult = await client.query<{ filename: string }>(
      'SELECT filename FROM schema_migrations',
    );
    const alreadyApplied = new Set(existingResult.rows.map((row) => row.filename));

    for (const filename of sqlFiles) {
      if (alreadyApplied.has(filename)) {
        continue;
      }

      const fullPath = path.join(migrationsDir, filename);
      const sql = await fs.readFile(fullPath, 'utf8');

      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (filename) VALUES ($1)', [filename]);
        await client.query('COMMIT');
        appliedNow.push(filename);
        logger.logEvent(
          'info',
          `Applied database migration ${filename}`,
          { event: 'db.migration.applied', filename },
          'DatabaseMigration',
        );
      } catch (error: unknown) {
        await client.query('ROLLBACK');
        throw error;
      }
    }

    return appliedNow;
  } finally {
    try {
      await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]);
    } finally {
      client.release();
    }
  }
}
