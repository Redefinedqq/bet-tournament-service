import { Decimal, POINTS_SCALE } from '../common/decimal';

export function calculatePoints(winAmount: Decimal, fxRate: Decimal): Decimal {
  if (winAmount.lte(0)) {
    return new Decimal(0);
  }
  return winAmount.mul(fxRate).toDecimalPlaces(POINTS_SCALE, Decimal.ROUND_HALF_UP);
}
