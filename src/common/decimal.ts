import Decimal from 'decimal.js';

Decimal.set({
  precision: 34,
  rounding: Decimal.ROUND_HALF_UP,
  toExpNeg: -12,
  toExpPos: 30,
});

export { Decimal };

export const POINTS_SCALE = 6;

export function toDecimal(value: string | number | Decimal): Decimal {
  return value instanceof Decimal ? value : new Decimal(value);
}

export function formatDecimalCanonical(value: string | Decimal): string {
  const decimal = toDecimal(value);
  return decimal.isZero() ? '0' : decimal.toFixed();
}

export function formatDbNumeric(value: Decimal): string {
  return value.toDecimalPlaces(POINTS_SCALE, Decimal.ROUND_HALF_UP).toFixed(POINTS_SCALE);
}
