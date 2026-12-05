import { parseBetEventPayload, PoisonPillError } from '../../src/bets/bet-event.schema';

describe('parseBetEventPayload', () => {
  const validBase = {
    betId: 'bet-001',
    playerId: 'player-001',
    currency: 'eur',
    stake: 10,
    winAmount: '25.50',
    settledAt: '2026-12-04T12:00:00.000Z',
  };

  it('parses valid payloads and normalizes currency to uppercase', () => {
    const parsed = parseBetEventPayload(validBase);
    expect(parsed.betId).toBe('bet-001');
    expect(parsed.playerId).toBe('player-001');
    expect(parsed.currency).toBe('EUR');
    expect(parsed.stake.toFixed()).toBe('10');
    expect(parsed.winAmount.toFixed()).toBe('25.5');
    expect(parsed.settledAt).toBe('2026-12-04T12:00:00.000Z');
  });

  it('accepts ISO 8601 timestamps with explicit offsets', () => {
    const parsed = parseBetEventPayload({
      ...validBase,
      settledAt: '2026-12-04T14:00:00+02:00',
    });
    expect(parsed.settledAt).toBe('2026-12-04T14:00:00+02:00');
  });

  it.each([
    ['NaN winAmount', { winAmount: Number.NaN }],
    ['Infinity winAmount', { winAmount: Number.POSITIVE_INFINITY }],
    ['-Infinity stake', { stake: Number.NEGATIVE_INFINITY }],
    ['negative number stake', { stake: -1 }],
    ['negative string winAmount', { winAmount: '-0.01' }],
    ['non-numeric string winAmount', { winAmount: '12abc' }],
    ['empty string stake', { stake: '   ' }],
    ['empty betId', { betId: '   ' }],
    ['empty playerId', { playerId: '' }],
    ['invalid ISO date', { settledAt: 'not-a-date' }],
    ['date without offset', { settledAt: '2026-12-04T12:00:00' }],
    ['impossible calendar date', { settledAt: '2026-13-45T00:00:00Z' }],
  ])('throws PoisonPillError for %s', (_label, override) => {
    expect(() => parseBetEventPayload({ ...validBase, ...override })).toThrow(PoisonPillError);
  });
});
