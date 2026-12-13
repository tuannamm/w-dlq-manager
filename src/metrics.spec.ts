import { meter } from '@lib-infrastructure/observability';
import { DlqMetrics } from './metrics';

jest.mock('@lib-infrastructure/observability', () => ({ meter: jest.fn() }));

test('aggregates queue counts by DLQ and status and throttles queries', async () => {
  let collect!: (result: { observe: jest.Mock }) => Promise<void>;
  const gauge = { addCallback: jest.fn((callback) => { collect = callback; }), removeCallback: jest.fn() };
  jest.mocked(meter).mockReturnValue({ createObservableGauge: () => gauge } as never);
  const summary = jest.fn().mockResolvedValue([
    { dlq: 'orders', parked: 2, redriving: 1, exhausted: 0 },
    { dlq: 'orders', parked: 3, redriving: 0, exhausted: 1 },
  ]);
  const metrics = new DlqMetrics({ summary } as never);
  const observe = jest.fn();
  await collect({ observe });
  await collect({ observe });
  expect(summary).toHaveBeenCalledTimes(1);
  expect(summary).toHaveBeenCalledWith(true);
  expect(observe).toHaveBeenCalledWith(5, { dlq: 'orders', status: 'parked' });
  metrics.onModuleDestroy();
  expect(gauge.removeCallback).toHaveBeenCalledWith(collect);
});
