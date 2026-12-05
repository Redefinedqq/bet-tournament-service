import { z } from 'zod';
import { Decimal } from '../common/decimal';

export const DEFAULT_FX_RATES_JSON = JSON.stringify({
  USD: '1',
  EUR: '1.08',
  GBP: '1.27',
  UAH: '0.024',
  BRL: '0.18',
  TRY: '0.029',
  PLN: '0.25',
});

const fxRateValueSchema = z
  .union([z.string(), z.number()])
  .superRefine((val, ctx) => {
    if (typeof val === 'number' && !Number.isFinite(val)) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: 'FX rate must be a finite positive number',
      });
      return;
    }
    if (typeof val === 'string' && val.trim().length === 0) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: 'FX rate string cannot be empty',
      });
      return;
    }
    try {
      const dec = new Decimal(val);
      if (!dec.isFinite() || dec.lte(0)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: 'FX rate must be strictly greater than 0',
        });
      }
    } catch {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: 'FX rate must be a valid decimal value',
      });
    }
  })
  .transform((val) => new Decimal(val));

const fxRatesRecordSchema = z
  .record(
    z
      .string()
      .trim()
      .min(2)
      .max(10)
      .regex(/^[A-Z0-9]+$/, 'Currency code must be uppercase alphanumeric'),
    fxRateValueSchema,
  )
  .refine((obj) => Object.keys(obj).length > 0, {
    message: 'FX_RATES_JSON must define at least one currency',
  });

export const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  DATABASE_URL: z.string().trim().min(1, 'DATABASE_URL is required'),
  PG_POOL_MAX: z.coerce.number().int().min(1).max(200).default(20),
  PG_IDLE_TIMEOUT_MS: z.coerce.number().int().min(500).default(30000),
  PG_CONNECTION_TIMEOUT_MS: z.coerce.number().int().min(500).default(5000),
  RABBITMQ_URL: z.string().trim().min(1, 'RABBITMQ_URL is required'),
  RMQ_PREFETCH: z.coerce.number().int().min(1).max(1000).default(10),
  RETRY_DELAY_MS: z.coerce.number().int().min(10).max(300000).default(2000),
  MAX_RETRIES: z.coerce.number().int().min(0).max(20).default(3),
  FX_RATES_JSON: z
    .string()
    .trim()
    .default(DEFAULT_FX_RATES_JSON)
    .transform((raw, ctx): ReadonlyMap<string, Decimal> => {
      let parsed: unknown;
      try {
        parsed = JSON.parse(raw);
      } catch {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: 'FX_RATES_JSON must be valid JSON',
        });
        return z.NEVER;
      }

      const validated = fxRatesRecordSchema.safeParse(parsed);
      if (!validated.success) {
        for (const issue of validated.error.issues) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            message: issue.message,
            path: issue.path,
          });
        }
        return z.NEVER;
      }

      return new Map<string, Decimal>(Object.entries(validated.data));
    }),
});

export type AppEnvConfig = z.infer<typeof envSchema>;

export function parseEnvConfig(rawEnv: Record<string, string | undefined>): AppEnvConfig {
  const result = envSchema.safeParse(rawEnv);
  if (!result.success) {
    const formatted = result.error.issues
      .map((issue) => `${issue.path.join('.') || 'env'}: ${issue.message}`)
      .join('; ');
    throw new Error(`Invalid environment configuration: ${formatted}`);
  }
  return result.data;
}
