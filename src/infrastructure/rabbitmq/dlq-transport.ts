import { Logger } from '@nestjs/common';
import { scheduleAutoRedrive } from '../../domain/auto-redrive';
import { randomUUID } from 'node:crypto';
import { RabbitMQLogger } from '@lib-infrastructure/rabbitmq';
import {
  connect,
  type AmqpConnectionManager,
  type ChannelWrapper,
} from 'amqp-connection-manager';
import type { ConfirmChannel, ConsumeMessage, Message, Options } from 'amqplib';
import { DlqStore, RedrivePublisher } from '../../application/ports';
import type { ParkedMessage } from '../../domain/message';
import type { DlqConfig } from '../../bootstrap/config';
import { parseMessage } from './headers';
import { isTransient } from '../persistence/transient-error';

export async function discoverQueues(
  config: DlqConfig,
  request: typeof fetch = fetch,
): Promise<string[]> {
  if (config.queues.length) return config.queues;
  const url = `${config.managementUrl!.replace(/\/+$/, '')}/api/queues/${encodeURIComponent(config.vhost)}`;
  const response = await request(url, {
    headers: {
      Authorization: `Basic ${Buffer.from(`${config.managementUser}:${config.managementPassword}`).toString('base64')}`,
    },
    signal: AbortSignal.timeout(config.timeoutMs),
  });
  if (!response.ok) throw new Error(`DLQ discovery HTTP ${response.status}`);
  const queues: unknown = await response.json();
  if (!Array.isArray(queues))
    throw new Error('Invalid queue discovery response');
  return queues.flatMap((queue) =>
    queue && typeof queue.name === 'string' && config.pattern.test(queue.name)
      ? [queue.name]
      : [],
  );
}
export class DlqTransport extends RedrivePublisher {
  private connection?: AmqpConnectionManager;
  private publisher?: ChannelWrapper;
  private consumers = new Map<string, ChannelWrapper>();
  private returned = new Set<string>();
  private pending = new Set<string>();
  private timer?: NodeJS.Timeout;
  private refreshing = false;
  private stopped = false;
  private readonly autoLogger = new Logger('DlqAutoRedrive');
  private readonly logger = new RabbitMQLogger(DlqTransport.name);
  constructor(
    private store: DlqStore,
    private config: DlqConfig,
  ) {
    super();
  }
  get ready() {
    return !!this.connection?.isConnected();
  }
  private open() {
    if (this.connection) return this.connection;
    const connection = connect([this.config.uri], {
      reconnectTimeInSeconds: 1,
      heartbeatIntervalInSeconds: 5,
      connectionOptions: { timeout: this.config.timeoutMs },
    });
    connection.on('disconnect', () =>
      this.logger.warn('RabbitMQ disconnected; reconnecting'),
    );
    connection.on('connectFailed', () =>
      this.logger.warn('RabbitMQ connection failed'),
    );
    this.connection = connection;
    return connection;
  }
  async start() {
    this.stopped = false;
    await this.open().connect({ timeout: this.config.timeoutMs });
    await this.refresh();
    this.timer = setInterval(() => {
      void this.refresh().catch(() =>
        this.logger.warn(
          'DLQ discovery failed; existing consumers remain active',
        ),
      );
    }, this.config.intervalMs);
    this.timer.unref();
  }
  async refresh() {
    if (this.refreshing || this.stopped) return;
    this.refreshing = true;
    try {
      const queues = await discoverQueues(this.config);
      for (const [queue, consumer] of this.consumers)
        if (!queues.includes(queue)) {
          this.consumers.delete(queue);
          await consumer.close();
        }
      for (const queue of queues) {
        if (this.consumers.has(queue)) continue;
        const consumer = this.open().createChannel({
          confirm: false,
          setup: async (channel: ConfirmChannel) => {
            await channel.prefetch(this.config.prefetch);
            // Passive consume: the manager must never create a DLQ or change topology.
            let consumerTag: string | undefined;
            const subscription = await channel.consume(
              queue,
              (message: ConsumeMessage | null) => {
                if (!message) {
                  this.consumers.delete(queue);
                  void consumer.close().catch(() => undefined);
                  return;
                }
                void this.parkDelivery(queue, message, () =>
                  channel.ack(message),
                ).catch(async (error) => {
                  this.logger.warn(
                    'Parking failed; delivery remains recoverable',
                  );
                  if (!isTransient(error)) {
                    // Keep the delivery unacked if even the minimal record cannot be written; operator intervention is required.
                    this.autoLogger.error({
                      event:
                        'DLQ parking paused: minimal record could not be persisted',
                      queue,
                      errorName: (error as Error)?.name,
                    });
                    if (consumerTag)
                      await channel.cancel(consumerTag).catch(() => undefined);
                    return;
                  }
                  await new Promise((resolve) =>
                    setTimeout(resolve, this.config.parkingRetryDelayMs),
                  );
                  try {
                    channel.nack(message, false, true);
                  } catch {
                    /* Closing channels requeue unacked deliveries. */
                  }
                });
              },
              { noAck: false },
            );
            consumerTag = subscription.consumerTag;
          },
        });
        consumer.on('error', () =>
          this.logger.warn('DLQ consumer channel failed; retrying'),
        );
        this.consumers.set(queue, consumer);
      }
    } finally {
      this.refreshing = false;
    }
  }
  async parkDelivery(
    dlq: string,
    message: ConsumeMessage,
    acknowledge: () => void | Promise<void>,
  ) {
    const parsed = parseMessage(
      dlq,
      message,
      this.config.inlinePayloadMaxBytes,
    );
    let parked = parsed;
    try {
      parked = scheduleAutoRedrive(
        parsed,
        await this.store.previous(parsed),
        this.config.autoRedrive,
      );
      await this.store.park(parked);
    } catch (error) {
      if (isTransient(error)) throw error;
      await this.store.parkFailure(parsed, error);
    }
    if (parked.status === 'exhausted')
      this.autoLogger.warn({
        event: 'DLQ automatic redrive exhausted',
        id: parked.id,
        sourceQueue: parked.sourceQueue,
        autoRedriveCount: parked.autoRedriveCount,
      });
    await acknowledge();
  }
  // A parking_failed record keeps the broker headers and properties aside as JSON.
  private async originalMetadata(
    message: ParkedMessage,
  ): Promise<Pick<ParkedMessage, 'headers' | 'properties'>> {
    if (!message.parkingError) return message;
    const raw = message.metadataState
      ? (
          await this.store.loadPayload({
            ...message,
            payloadRef: message.metadataRef,
            payloadState: message.metadataState,
          })
        ).toString('utf8')
      : message.metadataRaw;
    if (raw === undefined) return message;
    // shortcut: a business header shaped exactly like a serialized Buffer is restored as one.
    return JSON.parse(raw, (_key, value) =>
      value?.type === 'Buffer' &&
      Array.isArray(value.data) &&
      Object.keys(value).length === 2
        ? Buffer.from(value.data)
        : value,
    );
  }
  async publish(message: ParkedMessage) {
    if (!message.sourceQueue || message.sourceQueue === message.dlq)
      throw new Error('Invalid source queue');
    if (!this.publisher) {
      this.publisher = this.open().createChannel({
        confirm: true,
        setup: async (channel: ConfirmChannel) => {
          channel.on('return', (returned: Message) => {
            const token = returned.properties.headers?.['x-dlq-transfer-id'];
            if (typeof token === 'string' && this.pending.has(token))
              this.returned.add(token);
          });
        },
      });
      this.publisher.on('error', (error) =>
        this.logger.warn('RabbitMQ publisher channel error', error),
      );
    }
    const publisher = this.publisher;
    const token = randomUUID();
    this.pending.add(token);
    try {
      const { headers, properties } = await this.originalMetadata(message);
      await publisher.publish(
        '',
        message.sourceQueue,
        await this.store.loadPayload(message),
        {
          ...properties,
          messageId: message.messageId,
          headers: {
            ...headers,
            'x-dlq-redrive-count': message.redriveCount + 1,
            'x-dlq-death-count': message.deathCount,
            'x-dlq-transfer-id': token,
          },
          persistent: true,
          mandatory: true,
          timeout: this.config.timeoutMs,
        } as Options.Publish,
      );
      if (this.returned.has(token))
        throw new Error('Source queue does not exist');
    } catch (error) {
      if (this.publisher === publisher) {
        this.publisher = undefined;
        await publisher.close().catch(() => undefined);
      }
      throw error;
    } finally {
      this.pending.delete(token);
      this.returned.delete(token);
    }
  }
  async stop() {
    this.stopped = true;
    clearInterval(this.timer);
    await Promise.all(
      [...this.consumers.values()].map((consumer) => consumer.close()),
    );
    this.consumers.clear();
    await this.publisher?.close();
    this.publisher = undefined;
    await this.connection?.close();
    this.connection = undefined;
  }
}
