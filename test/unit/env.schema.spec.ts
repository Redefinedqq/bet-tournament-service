import { parseEnvConfig } from '../../src/config/env.schema';

describe('parseEnvConfig', () => {
  const baseEnv = {
    DATABASE_URL: 'postgresql://postgres:postgres@localhost:5432/bet_tournament',
    RABBITMQ_URL: 'amqp://guest:guest@localhost:5672',
  };

  it('applies defaults including FX_RATES_JSON when optional vars are omitted', () => {
    const config = parseEnvConfig(baseEnv);
    expect(config.PORT).toBe(3000);
    expect(config.MAX_RETRIES).toBe(3);
    expect(config.RETRY_DELAY_MS).toBe(2000);
    expect(config.RMQ_PREFETCH).toBe(10);
    expect(config.FX_RATES_JSON.get('USD')?.toFixed()).toBe('1');
    expect(config.FX_RATES_JSON.get('EUR')?.toFixed()).toBe('1.08');
    expect(config.FX_RATES_JSON.get('GBP')?.toFixed()).toBe('1.27');
    expect(config.FX_RATES_JSON.get('UAH')?.toFixed()).toBe('0.024');
    expect(config.FX_RATES_JSON.get('BRL')?.toFixed()).toBe('0.18');
    expect(config.FX_RATES_JSON.get('TRY')?.toFixed()).toBe('0.029');
    expect(config.FX_RATES_JSON.get('PLN')?.toFixed()).toBe('0.25');
  });

  it('rejects missing required vars and invalid FX rates', () => {
    expect(() => parseEnvConfig({ RABBITMQ_URL: baseEnv.RABBITMQ_URL })).toThrow(
      /DATABASE_URL/,
    );
    expect(() =>
      parseEnvConfig({
        ...baseEnv,
        FX_RATES_JSON: 'not-json',
      }),
    ).toThrow(/FX_RATES_JSON/);
    expect(() =>
      parseEnvConfig({
        ...baseEnv,
        FX_RATES_JSON: '{"USD":"0"}',
      }),
    ).toThrow(/greater than 0/);
    expect(() =>
      parseEnvConfig({
        ...baseEnv,
        FX_RATES_JSON: '{}',
      }),
    ).toThrow(/at least one currency/);
  });
});
