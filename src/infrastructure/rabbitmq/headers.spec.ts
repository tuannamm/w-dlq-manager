import type { ConsumeMessage } from 'amqplib';
import { parseMessage } from './headers';
import { parkingKey } from '../../domain/message';

function message(
  headers: Record<string, any> = {},
  messageId: string | undefined = 'event-1',
  payload = '{"type":"task","action":"created","data":{}}',
): ConsumeMessage {
  return {
    content: Buffer.from(payload),
    properties: { headers, messageId },
    fields: { exchange: 'failed.dlx', routingKey: 'source' },
  } as ConsumeMessage;
}
describe('dead-letter headers and identity', () => {
  it.each([
    [null],
    [null, 'bad', [], { time: null }],
    [
      {
        count: Symbol('bad'),
        reason: {},
        exchange: 42,
        'routing-keys': [null, 42, 'event.key'],
      },
    ],
  ])('tolerates malformed optional x-death entries %j', (deaths) => {
    expect(() =>
      parseMessage('source.dlq', message({ 'x-death': deaths })),
    ).not.toThrow();
    expect(
      parseMessage('source.dlq', message({ 'x-death': deaths })).sourceQueue,
    ).toBe('source');
  });
  it('reads broker death headers, original routing, bytes, and properties', () => {
    const first = new Date('2026-01-01T00:00:00Z');
    expect(
      parseMessage(
        'source.dlq',
        message({
          'x-death': [
            {
              queue: 'source',
              reason: 'rejected',
              count: 3,
              time: first,
              exchange: 'events',
              'routing-keys': ['task.created'],
            },
          ],
        }),
      ),
    ).toMatchObject({
      sourceQueue: 'source',
      deathCount: 3,
      firstDeathAt: first,
      deathReason: 'rejected',
      originalExchange: 'events',
      originalRoutingKeys: ['task.created'],
      type: 'task.created',
      status: 'parked',
      redriveCount: 0,
    });
  });
  it('reads library terminal error and origin when x-death names a retry queue', () => {
    expect(
      parseMessage(
        'source.dlq',
        message({
          'x-origin-queue': 'source',
          'x-failure-reason': 'attempts-exhausted',
          'x-error': '{"message":"failed"}',
          'x-original-exchange': 'events',
          'x-original-routing-key': 'task.created',
          'x-death': [{ queue: 'source.retry.5s', count: 1 }],
        }),
      ),
    ).toMatchObject({
      sourceQueue: 'source',
      lastError: '{"message":"failed"}',
      deathReason: 'attempts-exhausted',
      originalExchange: 'events',
      originalRoutingKeys: ['task.created'],
    });
  });
  it('keeps fallback identity stable across delivery and changes it for a new death', () => {
    const input = message(
      {
        'x-death': [
          { queue: 'source', count: 1, time: new Date('2026-01-01') },
        ],
      },
      '',
      'binary payload',
    );
    const parked = parseMessage('source.dlq', input);
    expect(parseMessage('source.dlq', input).id).toBe(parked.id);
    expect(parked.payload).toBeUndefined();
    expect(Buffer.from(parked.payloadRaw, 'base64').toString()).toBe(
      'binary payload',
    );
    input.properties.headers!['x-death'][0].time = new Date('2026-01-02');
    expect(parseMessage('source.dlq', input).id).not.toBe(parked.id);
  });
  it('uses separate fallback keys for different bytes without message IDs', () => {
    expect(parseMessage('source.dlq', message({}, '', 'a')).id).not.toBe(
      parseMessage('source.dlq', message({}, '', 'b')).id,
    );
  });
  it('increments terminal generations even when old broker death count is higher', () => {
    const parked = parseMessage(
      'source.dlq',
      message({ 'x-death': [{ count: 5, queue: 'source' }] }),
    );
    const again = parseMessage(
      'source.dlq',
      message({
        'x-death': [{ count: 5, queue: 'source' }],
        'x-dlq-redrive-count': 1,
        'x-dlq-death-count': parked.deathCount,
      }),
    );
    expect(again.deathCount).toBe(6);
    expect(again.redriveCount).toBe(1);
    expect(again.id).not.toBe(parked.id);
  });
  it('defaults source queue and hashes the exact identity tuple', () => {
    const parked = parseMessage('source.dlq', message());
    expect(parked.sourceQueue).toBe('source');
    expect(parked.id).toBe(parkingKey('source.dlq', 'event-1', 1));
    expect(parkingKey('a|b', 'c', 1)).not.toBe(parkingKey('a', 'b|c', 1));
  });
});
