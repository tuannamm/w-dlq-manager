import { resolveConfig } from '../../bootstrap/config';
import { discoverQueues } from './dlq-transport';

describe('DLQ discovery and configuration', () => {
  const env = {
    RABBITMQ_URI: 'amqp://test:secret@localhost:5672/%2F',
    RABBITMQ_MANAGEMENT_URL: 'http://localhost:15672',
  };
  it('defaults automatic retries and validates policy overrides', () => {
    expect(resolveConfig(env).autoRedrive).toEqual({
      enabled: true,
      delaysMs: [600000, 3600000, 21600000],
      exclude: [],
      scanIntervalMs: 60000,
    });
    expect(
      resolveConfig({
        ...env,
        DLQ_AUTO_REDRIVE_ENABLED: 'false',
        DLQ_AUTO_REDRIVE_DELAYS: '10,20',
        DLQ_AUTO_REDRIVE_EXCLUDE: 'a, b',
        DLQ_AUTO_REDRIVE_SCAN_INTERVAL: '5',
      }).autoRedrive,
    ).toEqual({
      enabled: false,
      delaysMs: [10, 20],
      exclude: ['a', 'b'],
      scanIntervalMs: 5,
    });
    for (const override of [
      { DLQ_AUTO_REDRIVE_ENABLED: 'yes' },
      { DLQ_AUTO_REDRIVE_DELAYS: '0' },
      { DLQ_AUTO_REDRIVE_DELAYS: '10,,20' },
      { DLQ_AUTO_REDRIVE_SCAN_INTERVAL: '-1' },
    ])
      expect(() => resolveConfig({ ...env, ...override })).toThrow();
  });
  it('defaults recovery to 60 seconds with a 30-second grace and validates overrides', () => {
    expect(resolveConfig(env)).toMatchObject({
      recoveryIntervalMs: 60000,
      recoveryGraceMs: 30000,
    });
    expect(
      resolveConfig({
        ...env,
        DLQ_REDRIVE_RECOVERY_INTERVAL: '1000',
        DLQ_REDRIVE_RECOVERY_GRACE_PERIOD: '500',
      }),
    ).toMatchObject({ recoveryIntervalMs: 1000, recoveryGraceMs: 500 });
    expect(() =>
      resolveConfig({ ...env, DLQ_REDRIVE_RECOVERY_INTERVAL: '0' }),
    ).toThrow();
    expect(() =>
      resolveConfig({ ...env, DLQ_REDRIVE_RECOVERY_GRACE_PERIOD: '-1' }),
    ).toThrow();
  });
  it('filters queue names and requests only the configured vhost with credentials', async () => {
    const request = jest.fn().mockResolvedValue({
      ok: true,
      json: async () => [
        { name: 'one.dlq' },
        { name: 'one' },
        { name: 'two.dlq' },
        {},
      ],
    });
    expect(await discoverQueues(resolveConfig(env), request)).toEqual([
      'one.dlq',
      'two.dlq',
    ]);
    expect(request.mock.calls[0][0]).toBe(
      'http://localhost:15672/api/queues/%2F',
    );
    expect(request.mock.calls[0][1].headers.Authorization).toBe(
      `Basic ${Buffer.from('test:secret').toString('base64')}`,
    );
  });
  it('explicit queues bypass Management API entirely', async () => {
    const request = jest.fn();
    expect(
      await discoverQueues(
        resolveConfig({
          RABBITMQ_URI: env.RABBITMQ_URI,
          DLQ_QUEUES: 'one.dlq,two.dlq,one.dlq',
        }),
        request,
      ),
    ).toEqual(['one.dlq', 'two.dlq']);
    expect(request).not.toHaveBeenCalled();
  });
  it('fails discovery on unauthorized or malformed responses', async () => {
    await expect(
      discoverQueues(
        resolveConfig(env),
        jest.fn().mockResolvedValue({ ok: false, status: 403 }),
      ),
    ).rejects.toThrow('403');
    await expect(
      discoverQueues(
        resolveConfig(env),
        jest.fn().mockResolvedValue({ ok: true, json: async () => ({}) }),
      ),
    ).rejects.toThrow('Invalid');
  });
  it.each([
    { RABBITMQ_URI: 'bad' },
    { DLQ_PREFETCH: '0' },
    { DLQ_RPC_PREFIX: 'bad prefix' },
    { DLQ_QUEUE_PATTERN: '[' },
    { DLQ_JOB_MAX_MESSAGES: '1.5' },
    { RABBITMQ_MANAGEMENT_URL: 'ftp://localhost' },
    { DLQ_MESSAGES_COLLECTION: 'system.bad' },
  ])('rejects invalid configuration %j', (override) => {
    expect(() => resolveConfig({ ...env, ...override })).toThrow();
  });
});
