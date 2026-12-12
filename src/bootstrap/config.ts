import type { AutoRedrivePolicy } from '../domain/auto-redrive';
export interface DlqConfig {
  autoRedrive: AutoRedrivePolicy;
  inlinePayloadMaxBytes: number;
  payloadBucket: string;
  payloadCleanupIntervalMs: number;
  payloadOrphanGraceMs: number;
  payloadSweepIntervalMs: number;
  parkingRetryDelayMs: number;
  jobLeaseMs: number;
  uri: string;
  managementUrl?: string;
  managementUser: string;
  managementPassword: string;
  vhost: string;
  queues: string[];
  pattern: RegExp;
  intervalMs: number;
  recoveryIntervalMs: number;
  recoveryGraceMs: number;
  prefetch: number;
  maxJob: number;
  batchSize: number;
  prefix: string;
  messagesCollection: string;
  jobsCollection: string;
  timeoutMs: number;
  host: string;
  port: number;
}
export function resolveConfig(env: NodeJS.ProcessEnv = process.env): DlqConfig {
  const text = (key: string, fallback = '') => env[key]?.trim() || fallback;
  const int = (key: string, fallback: number, max = 2147483647) => {
    const value = Number(env[key] ?? fallback);
    if (!Number.isSafeInteger(value) || value < 1 || value > max)
      throw new Error(`Invalid ${key}`);
    return value;
  };
  let uri: URL;
  try {
    uri = new URL(text('RABBITMQ_URI'));
    if (!['amqp:', 'amqps:'].includes(uri.protocol)) throw new Error();
  } catch {
    throw new Error('Invalid RABBITMQ_URI');
  }
  const managementUrl = text('RABBITMQ_MANAGEMENT_URL') || undefined;
  if (managementUrl) {
    let url: URL;
    try {
      url = new URL(managementUrl);
    } catch {
      throw new Error('Invalid RABBITMQ_MANAGEMENT_URL');
    }
    if (
      !['http:', 'https:'].includes(url.protocol) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash
    )
      throw new Error('Invalid RABBITMQ_MANAGEMENT_URL');
  }
  const queues = text('DLQ_QUEUES')
    .split(',')
    .map((q) => q.trim())
    .filter(Boolean);
  if (
    queues.some(
      (q) =>
        q.startsWith('amq.') ||
        Buffer.byteLength(q) > 255 ||
        Array.from(q).some((c) => c.charCodeAt(0) < 32),
    )
  )
    throw new Error('Invalid DLQ_QUEUES');
  if (!queues.length && !managementUrl)
    throw new Error('DLQ_QUEUES or RABBITMQ_MANAGEMENT_URL is required');
  const prefix = text('DLQ_RPC_PREFIX', 'dlq');
  if (!/^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$/.test(prefix))
    throw new Error('Invalid DLQ_RPC_PREFIX');
  const collection = (key: string, fallback: string) => {
    const value = text(key, fallback);
    if (
      value.startsWith('system.') ||
      value.includes('\0') ||
      value.includes('$')
    )
      throw new Error(`Invalid ${key}`);
    return value;
  };
  const messagesCollection = collection(
    'DLQ_MESSAGES_COLLECTION',
    'dlq_messages',
  );
  const jobsCollection = collection('DLQ_JOBS_COLLECTION', 'dlq_jobs');
  if (messagesCollection === jobsCollection)
    throw new Error('DLQ collections must differ');
  const enabled = text('DLQ_AUTO_REDRIVE_ENABLED', 'true');
  if (!['true', 'false'].includes(enabled))
    throw new Error('Invalid DLQ_AUTO_REDRIVE_ENABLED');
  const delays = text('DLQ_AUTO_REDRIVE_DELAYS', '600000,3600000,21600000');
  if (
    !/^\d+(,\d+)*$/.test(delays) ||
    delays
      .split(',')
      .some(
        (value) =>
          !Number.isSafeInteger(Number(value)) ||
          Number(value) < 1 ||
          Number(value) > 2147483647,
      )
  )
    throw new Error('Invalid DLQ_AUTO_REDRIVE_DELAYS');
  return {
    autoRedrive: {
      enabled: enabled === 'true',
      delaysMs: delays.split(',').map(Number),
      exclude: text('DLQ_AUTO_REDRIVE_EXCLUDE')
        .split(',')
        .map((queue) => queue.trim())
        .filter(Boolean),
      scanIntervalMs: int('DLQ_AUTO_REDRIVE_SCAN_INTERVAL', 60000),
    },
    inlinePayloadMaxBytes: int('DLQ_INLINE_PAYLOAD_MAX_BYTES', 1048576),
    payloadBucket: collection('DLQ_PAYLOAD_BUCKET', 'dlq_payloads'),
    payloadCleanupIntervalMs: int('DLQ_PAYLOAD_CLEANUP_INTERVAL', 60000),
    payloadOrphanGraceMs: int('DLQ_PAYLOAD_ORPHAN_GRACE_PERIOD', 3_600_000),
    payloadSweepIntervalMs: int('DLQ_PAYLOAD_SWEEP_INTERVAL', 86_400_000),
    parkingRetryDelayMs: int('DLQ_PARKING_RETRY_DELAY', 1000),
    jobLeaseMs: int('DLQ_JOB_LEASE_MS', 30000),
    uri: uri.toString(),
    managementUrl,
    managementUser: text(
      'RABBITMQ_MANAGEMENT_USER',
      decodeURIComponent(uri.username),
    ),
    managementPassword: text(
      'RABBITMQ_MANAGEMENT_PASSWORD',
      decodeURIComponent(uri.password),
    ),
    vhost: text(
      'RABBITMQ_VHOST',
      decodeURIComponent(uri.pathname.slice(1)) || '/',
    ),
    queues: [...new Set(queues)],
    pattern: new RegExp(text('DLQ_QUEUE_PATTERN', '\\.dlq$')),
    intervalMs: int('DLQ_DISCOVERY_INTERVAL', 60_000),
    recoveryIntervalMs: int('DLQ_REDRIVE_RECOVERY_INTERVAL', 60_000),
    recoveryGraceMs: int('DLQ_REDRIVE_RECOVERY_GRACE_PERIOD', 30_000),
    prefetch: int('DLQ_PREFETCH', 10, 1000),
    maxJob: int('DLQ_JOB_MAX_MESSAGES', 1000, 100000),
    batchSize: int('DLQ_JOB_BATCH_SIZE', 25, 1000),
    prefix,
    messagesCollection,
    jobsCollection,
    timeoutMs: int('DLQ_TIMEOUT_MS', 10000, 120000),
    host: text('DLQ_HOST', '127.0.0.1'),
    port: int('PORT', 4011, 65535),
  };
}
