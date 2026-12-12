import { DEFAULT_AUTO_REDRIVE, scheduleAutoRedrive } from './auto-redrive';
import type { ParkedMessage } from './message';

const message = (overrides: Partial<ParkedMessage> = {}) =>
  ({
    id: 'new',
    messageId: 'event',
    sourceQueue: 'source',
    dlq: 'source.dlq',
    parkedAt: new Date('2026-01-01'),
    autoRedriveCount: 0,
    ...overrides,
  }) as ParkedMessage;
describe('automatic scheduling and chain inheritance', () => {
  it.each([0, 1, 2])(
    'schedules generation %i from parkedAt using its inherited count',
    (count) => {
      const scheduled = scheduleAutoRedrive(
        message(),
        message({ id: 'previous', autoRedriveCount: count }),
        DEFAULT_AUTO_REDRIVE,
      );
      expect(scheduled).toMatchObject({
        previousId: 'previous',
        autoRedriveCount: count,
        status: 'parked',
        nextAutoRedriveAt: new Date(
          Date.parse('2026-01-01') + DEFAULT_AUTO_REDRIVE.delaysMs[count],
        ),
      });
    },
  );
  it('exhausts a chain after its budget, including after a manual extra chance', () => {
    const previous = message({
      id: 'previous',
      autoRedriveCount: 3,
      status: 'redriven',
    });
    expect(
      scheduleAutoRedrive(message(), previous, DEFAULT_AUTO_REDRIVE),
    ).toMatchObject({
      status: 'exhausted',
      autoRedriveCount: 3,
      nextAutoRedriveAt: null,
    });
  });
  it('does not schedule disabled or excluded queues', () => {
    for (const policy of [
      { ...DEFAULT_AUTO_REDRIVE, enabled: false },
      { ...DEFAULT_AUTO_REDRIVE, exclude: ['source'] },
      { ...DEFAULT_AUTO_REDRIVE, exclude: ['source.dlq'] },
    ])
      expect(
        scheduleAutoRedrive(message(), undefined, policy).nextAutoRedriveAt,
      ).toBeNull();
  });
  it('uses the per-document count when there is no message identity', () => {
    expect(
      scheduleAutoRedrive(
        message({ messageId: undefined, autoRedriveCount: 1 }),
        undefined,
        DEFAULT_AUTO_REDRIVE,
      ),
    ).toMatchObject({
      autoRedriveCount: 1,
      nextAutoRedriveAt: new Date(Date.parse('2026-01-01') + 3600000),
    });
  });
});
