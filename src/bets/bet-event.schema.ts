import { z } from 'zod';
import { Decimal } from '../common/decimal';

export class PoisonPillError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PoisonPillError';
  }
}

const DECIMAL_STRING_REGEX = /^(?:\d+\.?\d*|\.\d+)$/;

const nonNegativeDecimalSchema = z
  .union([z.number(), z.string()])
  .superRefine((val, ctx) => {
    if (typeof val === 'number') {
      if (!Number.isFinite(val) || val < 0) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: 'Amount must be a finite non-negative number',
        });
      }
      return;
    }

    const trimmed = val.trim();
    if (!DECIMAL_STRING_REGEX.test(trimmed)) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: 'Amount string must be a valid non-negative decimal',
      });
      return;
    }

    try {
      const dec = new Decimal(trimmed);
      if (!dec.isFinite() || dec.lt(0)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: 'Amount must be a finite non-negative decimal',
        });
      }
    } catch {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: 'Amount must be a valid decimal',
      });
    }
  })
  .transform((val) => {
    const normalized = typeof val === 'string' ? val.trim() : val;
    return new Decimal(normalized);
  });

export const betEventSchema = z.object({
  betId: z.string().trim().min(1, 'betId must be a non-empty string'),
  playerId: z.string().trim().min(1, 'playerId must be a non-empty string'),
  currency: z
    .string()
    .trim()
    .min(2, 'currency must be at least 2 characters')
    .max(10, 'currency must be at most 10 characters')
    .transform((val) => val.toUpperCase()),
  stake: nonNegativeDecimalSchema,
  winAmount: nonNegativeDecimalSchema,
  settledAt: z
    .string()
    .datetime({ offset: true, message: 'settledAt must be a valid ISO 8601 timestamp' }),
});

export type BetEventPayload = z.infer<typeof betEventSchema>;

export function parseBetEventPayload(raw: unknown): BetEventPayload {
  const result = betEventSchema.safeParse(raw);
  if (!result.success) {
    const details = result.error.issues
      .map((issue) => `${issue.path.join('.') || 'payload'}: ${issue.message}`)
      .join('; ');
    throw new PoisonPillError(`Invalid bet event payload: ${details}`);
  }
  return result.data;
}
