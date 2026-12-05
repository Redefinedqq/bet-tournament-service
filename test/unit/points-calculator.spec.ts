import { Decimal, formatDbNumeric, formatDecimalCanonical } from '../../src/common/decimal';
import { calculatePoints } from '../../src/bets/points-calculator';

describe('calculatePoints & Decimal formatting', () => {
  it('computes exact FX conversions without IEEE-754 float drift', () => {
    expect(calculatePoints(new Decimal('100'), new Decimal('1')).toFixed()).toBe('100');
    expect(calculatePoints(new Decimal('19.99'), new Decimal('1.08')).toFixed()).toBe('21.5892');
    expect(calculatePoints(new Decimal('10'), new Decimal('1.27')).toFixed()).toBe('12.7');
    expect(calculatePoints(new Decimal('1000'), new Decimal('0.024')).toFixed()).toBe('24');
    expect(calculatePoints(new Decimal('0.1'), new Decimal('0.2')).toFixed()).toBe('0.02');
  });

  it('rounds to 6 decimal places using ROUND_HALF_UP', () => {
    expect(calculatePoints(new Decimal('0.0000015'), new Decimal('1')).toFixed()).toBe('0.000002');
    expect(calculatePoints(new Decimal('0.0000014'), new Decimal('1')).toFixed()).toBe('0.000001');
    expect(calculatePoints(new Decimal('1.2345675'), new Decimal('1')).toFixed()).toBe('1.234568');
  });

  it('returns 0 when winAmount is 0', () => {
    expect(calculatePoints(new Decimal('0'), new Decimal('1.27')).toFixed()).toBe('0');
  });

  it('formats canonical points and DB numeric(20,6) strings without scientific notation', () => {
    expect(formatDecimalCanonical('108.000000')).toBe('108');
    expect(formatDecimalCanonical('12.500000')).toBe('12.5');
    expect(formatDecimalCanonical('0.000000')).toBe('0');
    expect(formatDecimalCanonical('0.000001')).toBe('0.000001');
    expect(formatDecimalCanonical('1000000000000.123456')).toBe('1000000000000.123456');

    expect(formatDbNumeric(new Decimal('42.5'))).toBe('42.500000');
    expect(formatDbNumeric(new Decimal('0'))).toBe('0.000000');
  });
});
