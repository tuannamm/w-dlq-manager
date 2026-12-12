import { createHash } from 'node:crypto';
import type { ConsumeMessage } from 'amqplib';
import { history, parkingKey, type ParkedMessage } from '../../domain/message';

function date(value: any): Date | undefined {
  const result =
    value instanceof Date
      ? value
      : typeof value === 'number'
        ? new Date(value * 1000)
        : value?.['!'] === 'timestamp' && typeof value.value === 'number'
          ? new Date(value.value * 1000)
          : undefined;
  return result && Number.isFinite(result.getTime()) ? result : undefined;
}
function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value) ?? 'Unknown error';
  } catch {
    return 'Unserializable error metadata';
  }
}
function count(value: unknown) {
  try {
    const n = Number(value);
    return Number.isSafeInteger(n) && n >= 0 ? n : 0;
  } catch {
    return 0;
  }
}
export function parseMessage(
  dlq: string,
  message: ConsumeMessage,
  inlineMaxBytes = 1048576,
): ParkedMessage {
  const rawHeaders = message.properties.headers;
  const headers =
    rawHeaders && typeof rawHeaders === 'object' && !Array.isArray(rawHeaders)
      ? rawHeaders
      : {};
  const deaths: any[] = Array.isArray(headers['x-death'])
    ? headers['x-death'].filter(
        (entry: unknown) =>
          entry !== null && typeof entry === 'object' && !Array.isArray(entry),
      )
    : [];
  const death = deaths[0] ?? {};
  const origin = headers['x-origin-queue'];
  // Retry TTL deaths describe a retry queue; terminal library publishes name the real origin explicitly.
  const sourceQueue =
    typeof origin === 'string' && origin.trim().length > 0
      ? origin
      : typeof death.queue === 'string' && death.queue.trim().length > 0
        ? death.queue
        : dlq.replace(/\.dlq$/, '');
  const redriveCount = count(headers['x-dlq-redrive-count']);
  // Library terminal publishes do not increment x-death; generations still need distinct identities.
  const deathCount = Math.max(
    count(death.count),
    count(headers['x-dlq-death-count']) + 1,
    redriveCount + 1,
  );
  const firstDeathAt =
    date(headers['x-first-death-time']) ??
    deaths
      .map((d) => date(d.time))
      .filter((d): d is Date => !!d)
      .sort((a, b) => a.getTime() - b.getTime())[0];
  let payload: any;
  try {
    if (message.content.length <= inlineMaxBytes)
      payload = JSON.parse(message.content.toString('utf8'));
  } catch {
    /* Preserve non-JSON bytes in payloadRaw. */
  }
  const messageId =
    typeof message.properties.messageId === 'string' &&
    message.properties.messageId
      ? message.properties.messageId
      : undefined;
  // shortcut: identical bytes without broker identity/time share a key; require publisher IDs when they must be distinct.
  const identity =
    messageId ??
    createHash('sha256')
      .update(message.content)
      .update(firstDeathAt?.toISOString() ?? '')
      .digest('hex');
  const rawError = headers['x-error'];
  const routingKeys = death['routing-keys'];
  const type =
    message.properties.type ||
    headers['x-event-type'] ||
    headers.type ||
    (payload?.type && payload?.action
      ? `${payload.type}.${payload.action}`
      : payload?.type);
  return {
    id: parkingKey(dlq, identity, deathCount),
    dlq,
    sourceQueue,
    originalExchange:
      [
        headers['x-original-exchange'],
        death.exchange,
        message.fields.exchange,
      ].find((value) => typeof value === 'string') ?? '',
    originalRoutingKeys:
      typeof headers['x-original-routing-key'] === 'string'
        ? [headers['x-original-routing-key']]
        : Array.isArray(routingKeys)
          ? routingKeys.filter((key) => typeof key === 'string')
          : [message.fields.routingKey],
    messageId,
    ...(typeof type === 'string' ? { type } : {}),
    headers,
    properties: Object.fromEntries(
      Object.entries(message.properties).filter(
        ([, value]) => value !== undefined,
      ),
    ),
    payloadRaw: message.content.toString('base64'),
    ...(payload === undefined ? {} : { payload }),
    deathCount,
    deathReason: [headers['x-failure-reason'], death.reason].find(
      (value) => typeof value === 'string',
    ),
    ...(rawError === undefined
      ? {}
      : {
          lastError:
            typeof rawError === 'string' ? rawError : safeJson(rawError),
        }),
    firstDeathAt,
    parkedAt: new Date(),
    status: 'parked',
    redriveCount,
    autoRedriveCount: 0,
    nextAutoRedriveAt: null,
    history: [history('park')],
  };
}
