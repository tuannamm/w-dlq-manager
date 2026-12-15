import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { createServer as createHttpServer } from 'node:http';
import { createServer } from 'node:net';
import { NestFactory } from '@nestjs/core';
import { Logger } from '@nestjs/common';
import { ClientProxyFactory, Transport } from '@nestjs/microservices';
import { firstValueFrom, timeout } from 'rxjs';
import { mongo } from 'mongoose';
import {
  connect,
  type ChannelModel,
  type ConfirmChannel,
  type GetMessage,
} from 'amqplib';
import {
  acquireTestInfra,
  createTestIndexes,
  type TestInfraScope,
} from '@lib-infrastructure/jest-preset/test-infra';
import { MongoDlqStore } from '../src/infrastructure/persistence/mongo-dlq.store';
import { DlqTransport } from '../src/infrastructure/rabbitmq/dlq-transport';
import { DlqManager } from '../src/application/dlq-manager';
import { resolveConfig, type DlqConfig } from '../src/bootstrap/config';
import { history } from '../src/domain/message';
import { parseMessage } from '../src/infrastructure/rabbitmq/headers';
import { DlqMapper } from '../src/infrastructure/persistence/dlq.entity';
import { indexDefinitions } from '../src/infrastructure/persistence/index-definitions';
import { AppModule } from '../src/app.module';
import type { AutoRedrivePolicy } from '../src/domain/auto-redrive';

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
async function until<T>(
  read: () => Promise<T>,
  accept: (value: T) => boolean = Boolean,
): Promise<T> {
  const end = Date.now() + 15000;
  while (Date.now() < end) {
    const value = await read();
    if (accept(value)) return value;
    await wait(30);
  }
  throw new Error('DLQ integration condition timed out');
}
describe('parking and redrive with real RabbitMQ and MongoDB', () => {
  let infra: TestInfraScope;
  let client: mongo.MongoClient;
  let db: mongo.Db;
  let connection: ChannelModel;
  let channel: ConfirmChannel;
  let store: MongoDlqStore;
  let transport: DlqTransport;
  let manager: DlqManager;
  let config: DlqConfig;
  let source: string;
  let dlq: string;
  const actor = { userId: 'admin', name: 'Admin' };
  beforeAll(async () => {
    infra = await acquireTestInfra({
      project: 'w-dlq-manager',
      suite: 'integration',
      services: ['mongo', 'rabbitmq'],
    });
    client = await new mongo.MongoClient(infra.mongo!.uri).connect();
    db = client.db(infra.mongo!.dbName);
    connection = await connect(infra.rabbitmq!.uri);
    channel = await connection.createConfirmChannel();
    await createTestIndexes(
      db,
      indexDefinitions.map(({ collection, keys, options, name }) => ({
        collection,
        keys,
        options: { ...options, name },
      })),
    );
  }, 180000);
  beforeEach(async () => {
    await db.collection('dlq_messages').deleteMany({});
    await db.collection('dlq_jobs').deleteMany({});
    source = `source-${randomUUID()}`;
    dlq = `${source}.dlq`;
    await channel.assertQueue(dlq, { durable: true });
    await channel.assertQueue(source, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': '',
        'x-dead-letter-routing-key': dlq,
      },
    });
    config = resolveConfig({
      RABBITMQ_URI: infra.rabbitmq!.uri,
      DLQ_QUEUES: dlq,
      DLQ_DISCOVERY_INTERVAL: '100',
    });
    store = new MongoDlqStore(db);
    transport = new DlqTransport(store, config);
    manager = new DlqManager(store, transport, 3, 1);
  });
  afterEach(async () => {
    await manager?.stop();
    await transport?.stop();
    await channel.deleteQueue(source);
    await channel.deleteQueue(dlq);
  });
  afterAll(async () => {
    await channel?.close();
    await connection?.close();
    await client?.close();
    await infra?.cleanup();
  });
  async function fail(
    id = randomUUID(),
    payload = Buffer.from('{"type":"task","action":"created","data":{}}'),
  ) {
    channel.sendToQueue(source, payload, {
      persistent: true,
      messageId: id,
      contentType: 'application/json',
      headers: { business: 'kept', binary: Buffer.from([0, 128, 255]) },
    });
    await channel.waitForConfirms();
    const delivery = await until(() => channel.get(source, { noAck: false }));
    channel.nack(delivery as GetMessage, false, false);
    return id;
  }
  async function parked(id: string) {
    return until(() =>
      store.messages.findOne({ messageId: id, status: 'parked' }),
    );
  }
  async function startAutomatic(overrides: Partial<AutoRedrivePolicy> = {}) {
    config = {
      ...config,
      autoRedrive: {
        ...config.autoRedrive,
        delaysMs: [80, 100],
        scanIntervalMs: 10,
        ...overrides,
      },
    };
    transport = new DlqTransport(store, config);
    manager = new DlqManager(
      store,
      transport,
      3,
      1,
      undefined,
      config.autoRedrive,
    );
    await transport.start();
    await manager.start();
  }
  it('automatically redrives once when the consumer recovers', async () => {
    await startAutomatic();
    const id = await fail();
    const row = await parked(id);
    expect(row).toMatchObject({
      autoRedriveCount: 0,
      nextAutoRedriveAt: expect.any(Date),
    });
    let deliveries = 0;
    const consumer = await channel.consume(source, (message) => {
      if (!message) return;
      deliveries++;
      void db
        .collection('auto_processed')
        .updateOne(
          { _id: message.properties.messageId as any },
          { $setOnInsert: { processed: true } },
          { upsert: true },
        )
        .then(() => channel.ack(message));
    });
    try {
      await until(
        async () =>
          (await db
            .collection('auto_processed')
            .countDocuments({ _id: id as any })) === 1,
      );
      await until(
        () => manager.get(row!._id),
        (message) => message.status === 'redriven',
      );
      await wait(200);
      expect(deliveries).toBe(1);
      expect(await manager.get(row!._id)).toMatchObject({
        autoRedriveCount: 1,
        nextAutoRedriveAt: null,
        history: expect.arrayContaining([
          expect.objectContaining({
            action: 'auto_redrive',
            actorId: 'system:auto-redrive',
          }),
        ]),
      });
    } finally {
      await channel.cancel(consumer.consumerTag);
    }
  });
  it('exhausts a failing chain, then grants exactly one manual chance without resetting automatic attempts', async () => {
    const warning = jest.spyOn(Logger.prototype, 'warn');
    await startAutomatic();
    const id = await fail();
    await parked(id);
    let attempts = 0;
    const consumer = await channel.consume(source, (message) => {
      if (message) {
        attempts++;
        channel.nack(message, false, false);
      }
    });
    try {
      const exhausted = await until(() =>
        store.messages.findOne({ messageId: id, status: 'exhausted' }),
      );
      expect(exhausted).toMatchObject({
        autoRedriveCount: 2,
        nextAutoRedriveAt: null,
        previousId: expect.any(String),
      });
      expect(attempts).toBe(2);
      // The warning is logged after parking returns, later than the row becomes visible.
      await until(async () =>
        warning.mock.calls.some(
          ([entry]) =>
            (entry as { event?: string }).event ===
            'DLQ automatic redrive exhausted',
        ),
      );
      expect(warning).toHaveBeenCalledWith(
        expect.objectContaining({
          event: 'DLQ automatic redrive exhausted',
          autoRedriveCount: 2,
        }),
      );
      expect(await manager.summary()).toMatchObject([
        { dlq, exhausted: 1, parked: 0 },
      ]);
      expect(await manager.list({ status: 'exhausted' })).toMatchObject({
        items: [{ autoRedriveCount: 2, nextAutoRedriveAt: null }],
      });
      await manager.redrive(exhausted!._id, actor);
      const again = await until(() =>
        store.messages.findOne({
          messageId: id,
          status: 'exhausted',
          _id: { $ne: exhausted!._id },
        }),
      );
      expect(again).toMatchObject({
        previousId: exhausted!._id,
        autoRedriveCount: 2,
        nextAutoRedriveAt: null,
      });
      await wait(200);
      expect(attempts).toBe(3);
      expect(await store.messages.countDocuments({ messageId: id })).toBe(4);
      expect(
        await manager.mutate('discard', [again!._id], actor),
      ).toMatchObject({ results: [{ status: 'discarded' }] });
    } finally {
      await channel.cancel(consumer.consumerTag);
    }
  });
  it.each(['source', 'dlq', 'disabled'])(
    'does not automatically redrive an excluded or disabled queue (%s)',
    async (mode) => {
      await startAutomatic({
        enabled: mode !== 'disabled',
        exclude: mode === 'source' ? [source] : mode === 'dlq' ? [dlq] : [],
      });
      const row = await parked(await fail());
      await wait(250);
      expect(await manager.get(row!._id)).toMatchObject({
        status: 'parked',
        autoRedriveCount: 0,
        nextAutoRedriveAt: null,
      });
      expect(await channel.get(source, { noAck: true })).toBe(false);
    },
  );
  it('two instances claim a due automatic attempt only once', async () => {
    config = {
      ...config,
      autoRedrive: {
        ...config.autoRedrive,
        delaysMs: [10],
        scanIntervalMs: 10,
      },
    };
    transport = new DlqTransport(store, config);
    await transport.start();
    const row = await parked(await fail());
    await wait(20);
    const publish = jest.spyOn(transport, 'publish');
    manager = new DlqManager(
      store,
      transport,
      3,
      1,
      undefined,
      config.autoRedrive,
    );
    const peer = new DlqManager(
      new MongoDlqStore(db),
      transport,
      3,
      1,
      undefined,
      config.autoRedrive,
    );
    try {
      await Promise.all([manager.autoRedrive(), peer.autoRedrive()]);
    } finally {
      await peer.stop();
    }
    expect(publish).toHaveBeenCalledTimes(1);
    expect(await manager.get(row!._id)).toMatchObject({
      status: 'redriven',
      autoRedriveCount: 1,
    });
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('recovers an unconfirmed automatic publish without spending another automatic attempt', async () => {
    config = {
      ...config,
      autoRedrive: {
        ...config.autoRedrive,
        delaysMs: [50],
        scanIntervalMs: 10,
      },
    };
    transport = new DlqTransport(store, config);
    const publish = jest
      .spyOn(transport, 'publish')
      .mockRejectedValueOnce(new Error('confirm lost'));
    manager = new DlqManager(
      store,
      transport,
      3,
      1,
      { intervalMs: 20, graceMs: 50, leaseMs: 1000 },
      config.autoRedrive,
    );
    await transport.start();
    await manager.start();
    const id = await fail();
    const row = await until(() =>
      store.messages.findOne({ messageId: id, status: 'redriven' }),
    );
    expect(row).toMatchObject({
      autoRedriveCount: 1,
      redriveCount: 1,
      nextAutoRedriveAt: null,
      history: expect.arrayContaining([
        expect.objectContaining({
          action: 'redrive_recovery_attempt',
          actorId: 'system:auto-redrive',
        }),
      ]),
    });
    expect(publish).toHaveBeenCalledTimes(2);
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('honors a reduced automatic budget for previously scheduled messages', async () => {
    await transport.start();
    const row = await parked(await fail());
    await store.messages.updateOne(
      { _id: row!._id },
      { $set: { autoRedriveCount: 1, nextAutoRedriveAt: new Date(0) } },
    );
    expect(
      await store.claimRedrive(
        row!._id,
        'parked',
        new Date(),
        'over-budget',
        new Date(Date.now() + 1000),
        [history('auto_redrive')],
        1,
      ),
    ).toBeNull();
    manager = new DlqManager(store, transport, 3, 1, undefined, {
      ...config.autoRedrive,
      delaysMs: [10],
    });
    const warn = jest
      .spyOn(console, 'warn')
      .mockImplementation(() => undefined);
    await manager.autoRedrive();
    expect(await manager.get(row!._id)).toMatchObject({
      status: 'exhausted',
      autoRedriveCount: 1,
      nextAutoRedriveAt: null,
    });
    expect(warn).toHaveBeenCalledTimes(1);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('links automatic counts by messageId and sourceQueue across DLQs and keeps different source chains separate', async () => {
    await transport.start();
    const row = await parked(await fail());
    await store.messages.updateOne(
      { _id: row!._id },
      { $set: { autoRedriveCount: 2 } },
    );
    const parsed = {
      ...(await manager.get(row!._id)),
      id: 'f'.repeat(64),
      dlq: 'another.dlq',
      deathCount: 2,
    };
    expect(await store.previous(parsed)).toMatchObject({
      id: row!._id,
      autoRedriveCount: 2,
    });
    expect(
      await store.previous({ ...parsed, sourceQueue: 'different' }),
    ).toBeUndefined();
  });
  it('bulk jobs include both parked and exhausted without spending automatic attempts', async () => {
    await transport.start();
    const one = await parked(await fail());
    const two = await parked(await fail());
    await store.messages.updateOne(
      { _id: two!._id },
      {
        $set: {
          status: 'exhausted',
          autoRedriveCount: 3,
          nextAutoRedriveAt: null,
        },
      },
    );
    const job = await manager.createJob({ dlq }, actor);
    expect(job.matched).toBe(2);
    expect(
      await until(
        () => manager.getJob(job.jobId),
        (job) => job.status === 'completed',
      ),
    ).toMatchObject({ done: 2, failed: 0 });
    expect(await manager.get(two!._id)).toMatchObject({
      autoRedriveCount: 3,
      status: 'redriven',
    });
    expect(await manager.get(one!._id)).toMatchObject({
      autoRedriveCount: 0,
      status: 'redriven',
    });
  });

  it('parks a payload above the inline limit in GridFS, reads detail, redrives exact bytes, and cleans deleted-document files', async () => {
    await transport.start();
    const bytes = Buffer.from(
      JSON.stringify({ data: 'x'.repeat(1024 * 1024) }),
    );
    const id = await fail(randomUUID(), bytes);
    const row = await until(() =>
      store.messages.findOne({ messageId: id, payloadState: 'stored' }),
    );
    expect(row).toMatchObject({
      payloadRef: expect.any(String),
      payloadSize: bytes.length,
    });
    expect(row!.payloadRaw).toBeUndefined();
    expect(row!.payload).toBeUndefined();
    expect(row!.payloadPreview!.length).toBeLessThanOrEqual(1024);
    expect(
      Buffer.from((await manager.get(row!._id)).payloadRaw!, 'base64'),
    ).toEqual(bytes);
    const download = new mongo.GridFSBucket(db, {
      bucketName: 'dlq_payloads',
    }).openDownloadStream(new mongo.ObjectId(row!.payloadRef));
    const chunks: Buffer[] = [];
    for await (const chunk of download) chunks.push(chunk);
    expect(Buffer.concat(chunks)).toEqual(bytes);
    await manager.redrive(row!._id, actor);
    const delivery = await until(() => channel.get(source, { noAck: true }));
    expect((delivery as GetMessage).content).toEqual(bytes);
    const cleaner = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
      inlineMaxBytes: 1048576,
      bucket: 'dlq_payloads',
      cleanupIntervalMs: 20,
      orphanGraceMs: 1,
      sweepIntervalMs: 20,
    });
    cleaner.onApplicationBootstrap();
    try {
      await wait(30);
      expect(
        await cleaner.payloads.files.findOne({
          _id: new mongo.ObjectId(row!.payloadRef),
        }),
      ).not.toBeNull();
      await store.messages.deleteOne({ _id: row!._id });
      await until(
        async () =>
          !(await cleaner.payloads.files.findOne({
            _id: new mongo.ObjectId(row!.payloadRef),
          })),
      );
      expect(
        await cleaner.payloads.chunks.countDocuments({
          files_id: new mongo.ObjectId(row!.payloadRef),
        }),
      ).toBe(0);
    } finally {
      await cleaner.onModuleDestroy();
    }
  }, 120000);
  it.each([
    ['chunk', 'protected'],
    ['file', 'protected'],
    ['chunk', 'fenced'],
    ['file', 'fenced'],
  ] as const)(
    'keeps a writer paused after its first %s safe when cleanup leaves it %s',
    async (stage, outcome) => {
      store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
        inlineMaxBytes: 100,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: outcome === 'fenced' ? 1 : 3_600_000,
      });
      transport = new DlqTransport(store, {
        ...config,
        inlinePayloadMaxBytes: 100,
      });
      manager = new DlqManager(store, transport);
      const bytes = Buffer.alloc(600000, 42);
      await fail(randomUUID(), bytes);
      const delivery = await until(() => channel.get(dlq, { noAck: false }));
      let release!: () => void;
      let paused!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const reached = new Promise<void>((resolve) => {
        paused = resolve;
      });
      let first = true;
      const insertChunk = store.payloads.chunks.insertOne.bind(
        store.payloads.chunks,
      );
      jest
        .spyOn(store.payloads.chunks, 'insertOne')
        .mockImplementation(async (chunk: any, options: any) => {
          if (first)
            chunk._id = new mongo.ObjectId(
              '00000001' + new mongo.ObjectId().toHexString().slice(8),
            );
          const result = await insertChunk(chunk, options);
          if (first) {
            first = false;
            if (stage === 'chunk') {
              paused();
              await gate;
            }
          }
          return result;
        });
      const insertFile = store.payloads.files.insertOne.bind(
        store.payloads.files,
      );
      jest
        .spyOn(store.payloads.files, 'insertOne')
        .mockImplementation(async (file: any, options: any) => {
          file.uploadDate = new Date(0);
          const result = await insertFile(file, options);
          if (stage === 'file') {
            paused();
            await gate;
          }
          return result;
        });
      let acked = false;
      const ack = () => {
        acked = true;
        channel.ack(delivery as GetMessage);
      };
      const parking = transport.parkDelivery(dlq, delivery as GetMessage, ack);
      const settled = parking.then(
        () => undefined,
        (error: Error) => error,
      );
      try {
        await reached;
        const pending = await store.messages.findOne({
          messageId: (delivery as GetMessage).properties.messageId,
        });
        expect(pending!.payloadState).toBe('uploading');
        expect(pending!.payloadRef).toBeUndefined();
        expect(pending!.pendingUploads).toHaveLength(1);
        const reference = pending!.pendingUploads![0].id;
        const files_id = new mongo.ObjectId(reference);
        expect(acked).toBe(false);
        await expect(manager.get(pending!._id)).rejects.toMatchObject({
          statusCode: 409,
          code: 'PAYLOAD_NOT_READY',
        });
        await expect(
          manager.redrive(pending!._id, actor),
        ).rejects.toMatchObject({ statusCode: 409, code: 'PAYLOAD_NOT_READY' });
        await wait(5);
        await store.cleanupPayloads();
        await store.sweepPayloads();
        const remaining = await store.payloads.chunks.countDocuments({
          files_id,
        });
        if (outcome === 'protected') expect(remaining).toBeGreaterThan(0);
        else expect(remaining).toBe(0);
        release();
        if (outcome === 'fenced') {
          expect(await settled).toMatchObject({
            message: 'Parking upload interrupted',
          });
          expect(acked).toBe(false);
          expect(await store.payloads.chunks.countDocuments({ files_id })).toBe(
            0,
          );
          expect(
            await store.payloads.files.findOne({ _id: files_id }),
          ).toBeNull();
          await transport.parkDelivery(dlq, delivery as GetMessage, ack);
        } else expect(await settled).toBeUndefined();
        const stored = await store.messages.findOne({ _id: pending!._id });
        expect(stored!.payloadState).toBe('stored');
        expect(stored!.payloadRef === reference).toBe(outcome === 'protected');
        expect(stored!.pendingUploads).toEqual([]);
        expect(acked).toBe(true);
        expect(
          await store.loadPayload((await store.get(pending!._id)) as any),
        ).toEqual(bytes);
      } finally {
        release();
        await settled;
      }
    },
    120000,
  );
  it.each(['chunk', 'file'] as const)(
    'uses a new upload id after a crash following the first %s and broker redelivery',
    async (stage) => {
      const options = {
        inlineMaxBytes: 100,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: 3_600_000,
      };
      store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', options);
      transport = new DlqTransport(store, {
        ...config,
        inlinePayloadMaxBytes: 100,
      });
      const bytes = Buffer.alloc(600000, 43);
      const id = await fail(randomUUID(), bytes);
      const crashed = await connect(infra.rabbitmq!.uri);
      const crashedChannel = await crashed.createChannel();
      const delivery = await until(() =>
        crashedChannel.get(dlq, { noAck: false }),
      );
      const collection =
        stage === 'chunk' ? store.payloads.chunks : store.payloads.files;
      const insert = collection.insertOne.bind(collection);
      const fault = jest
        .spyOn(collection, 'insertOne')
        .mockImplementationOnce(async (document: any, writeOptions: any) => {
          await insert(document, writeOptions);
          throw Object.assign(new Error('simulated upload crash'), {
            code: 'ECONNRESET',
          });
        });
      // A dead process cannot clean up after itself.
      jest
        .spyOn(store.payloads, 'remove')
        .mockRejectedValueOnce(new Error('process gone'));
      await expect(
        transport.parkDelivery(dlq, delivery as GetMessage, () =>
          crashedChannel.ack(delivery as GetMessage),
        ),
      ).rejects.toThrow('simulated upload crash');
      const pending = await store.messages.findOne({ messageId: id });
      expect(pending!.payloadState).toBe('uploading');
      expect(pending!.payloadRef).toBeUndefined();
      const dead = pending!.pendingUploads![0].id;
      fault.mockRestore();
      await crashed.close();
      store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', options);
      transport = new DlqTransport(store, {
        ...config,
        inlinePayloadMaxBytes: 100,
      });
      manager = new DlqManager(store, transport);
      await transport.start();
      const stored = await until(() =>
        store.messages.findOne({ messageId: id, payloadState: 'stored' }),
      );
      const reference = stored!.payloadRef!;
      expect(reference).not.toBe(dead);
      expect(await store.messages.countDocuments({ messageId: id })).toBe(1);
      expect(
        await store.loadPayload((await store.get(stored!._id)) as any),
      ).toEqual(bytes);
      expect(
        await store.payloads.chunks.countDocuments({
          files_id: new mongo.ObjectId(reference),
        }),
      ).toBe(Math.ceil(bytes.length / (255 * 1024)));
      await until(
        async () => (await channel.checkQueue(dlq)).messageCount === 0,
      );
      const files_id = new mongo.ObjectId(dead);
      await store.cleanupPayloads();
      expect(
        await store.payloads.chunks.countDocuments({ files_id }),
      ).toBeGreaterThan(0);
      const cleaner = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
        ...options,
        orphanGraceMs: 1,
      });
      await wait(5);
      await cleaner.cleanupPayloads();
      expect(await cleaner.payloads.chunks.countDocuments({ files_id })).toBe(
        0,
      );
      expect(
        (await store.messages.findOne({ _id: stored!._id }))!.pendingUploads,
      ).toEqual([]);
      expect(
        await store.loadPayload((await store.get(stored!._id)) as any),
      ).toEqual(bytes);
    },
    120000,
  );
  it.each([
    ['first', 0, 1],
    ['second', 1, 0],
  ] as const)(
    'keeps the published bytes when the %s of two overlapping duplicate deliveries finishes first',
    async (_order, winner, loser) => {
      const options = {
        inlineMaxBytes: 100,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: 3_600_000,
      };
      const bytes = Buffer.alloc(600000);
      for (let i = 0; i < bytes.length; i++) bytes[i] = i % 251;
      const input = parseMessage(dlq, {
        content: bytes,
        properties: { messageId: randomUUID(), headers: {} },
        fields: { exchange: '', routingKey: source },
      } as GetMessage);
      const writers: {
        release: () => void;
        reached: Promise<void>;
        parking: Promise<void>;
      }[] = [];
      for (let n = 0; n < 2; n++) {
        const writer = new MongoDlqStore(
          db,
          'dlq_messages',
          'dlq_jobs',
          options,
        );
        let release!: () => void;
        let paused!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const reached = new Promise<void>((resolve) => {
          paused = resolve;
        });
        const insert = writer.payloads.chunks.insertOne.bind(
          writer.payloads.chunks,
        );
        jest
          .spyOn(writer.payloads.chunks, 'insertOne')
          .mockImplementationOnce(async (chunk: any, writeOptions: any) => {
            const result = await insert(chunk, writeOptions);
            paused();
            await gate;
            return result;
          });
        writers.push({ release, reached, parking: writer.park(input) });
        await reached;
      }
      const read = async () =>
        Buffer.from((await manager.get(input.id)).payloadRaw!, 'base64');
      try {
        const ids = (await store.messages.findOne({
          _id: input.id,
        }))!.pendingUploads!.map((upload) => upload.id);
        expect(new Set(ids).size).toBe(2);
        await expect(read()).rejects.toMatchObject({
          code: 'PAYLOAD_NOT_READY',
        });
        writers[winner].release();
        await writers[winner].parking;
        // The other upload is still half written.
        await store.cleanupPayloads();
        await store.sweepPayloads();
        expect(await read()).toEqual(bytes);
        expect(
          await store.payloads.chunks.countDocuments({
            files_id: new mongo.ObjectId(ids[loser]),
          }),
        ).toBe(1);
        writers[loser].release();
        await writers[loser].parking;
        const row = await store.messages.findOne({ _id: input.id });
        expect(row!.payloadRef).toBe(ids[winner]);
        expect(row!.pendingUploads).toEqual([]);
        expect(await read()).toEqual(bytes);
        const files_id = new mongo.ObjectId(ids[loser]);
        expect(await store.payloads.chunks.countDocuments({ files_id })).toBe(
          0,
        );
        expect(
          await store.payloads.files.findOne({ _id: files_id }),
        ).toBeNull();
      } finally {
        for (const writer of writers) writer.release();
        await Promise.allSettled(writers.map((writer) => writer.parking));
      }
    },
    120000,
  );
  it('never reuses a removed document file id when the same parking identity arrives again', async () => {
    store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
      inlineMaxBytes: 100,
      bucket: 'dlq_payloads',
      cleanupIntervalMs: 60000,
      orphanGraceMs: 1,
    });
    const input = parseMessage(dlq, {
      content: Buffer.alloc(2000, 42),
      properties: { messageId: randomUUID(), headers: {} },
      fields: { exchange: '', routingKey: source },
    } as GetMessage);
    await store.park(input);
    const first = await store.get(input.id);
    await store.messages.deleteOne({ _id: input.id });
    await store.park(input);
    const second = await store.get(input.id);
    expect(second!.payloadRef).not.toBe(first!.payloadRef);
    await wait(5);
    await store.sweepPayloads();
    expect(
      await store.payloads.files.findOne({
        _id: new mongo.ObjectId(first!.payloadRef),
      }),
    ).toBeNull();
    expect(await store.loadPayload(second!)).toEqual(Buffer.alloc(2000, 42));
  });
  it('reserves externalized error metadata before writing it and protects that reference during cleanup', async () => {
    store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
      inlineMaxBytes: 100,
      bucket: 'dlq_payloads',
      cleanupIntervalMs: 60000,
      orphanGraceMs: 3_600_000,
    });
    manager = new DlqManager(store, transport);
    const input = parseMessage(dlq, {
      content: Buffer.from('raw'),
      properties: { headers: { business: 'x'.repeat(2000) } },
      fields: { exchange: '', routingKey: source },
    } as GetMessage);
    let release!: () => void;
    let paused!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const reached = new Promise<void>((resolve) => {
      paused = resolve;
    });
    const insert = store.payloads.files.insertOne.bind(store.payloads.files);
    jest
      .spyOn(store.payloads.files, 'insertOne')
      .mockImplementationOnce(async (file: any, options: any) => {
        file.uploadDate = new Date(0);
        const result = await insert(file, options);
        paused();
        await gate;
        return result;
      });
    const parking = store.parkFailure(input, new Error('bad metadata'));
    try {
      await reached;
      const pending = await store.messages.findOne({ _id: input.id });
      expect(pending!.metadataState).toBe('uploading');
      await store.cleanupPayloads();
      await expect(manager.get(input.id)).rejects.toMatchObject({
        code: 'PAYLOAD_NOT_READY',
      });
      release();
      await parking;
      expect(
        JSON.parse((await manager.get(input.id)).metadataRaw!).headers.business,
      ).toBe('x'.repeat(2000));
    } finally {
      release();
      await parking;
    }
  }, 120000);
  it('sweeps only when the persisted last sweep is due, once across instances and restarts', async () => {
    const options = {
      inlineMaxBytes: 100,
      bucket: `sweep_${randomUUID()}`,
      cleanupIntervalMs: 60000,
      orphanGraceMs: 1,
      sweepIntervalMs: 3_600_000,
    };
    const sweeps: string[] = [];
    const instance = (name: string) => {
      const created = new MongoDlqStore(
        db,
        'dlq_messages',
        'dlq_jobs',
        options,
      );
      jest.spyOn(created, 'sweepPayloads').mockImplementation(async () => {
        sweeps.push(name);
      });
      return created;
    };
    const record = () =>
      store.control.findOne({ _id: `sweep:${options.bucket}` });
    await Promise.all([instance('a').sweepIfDue(), instance('b').sweepIfDue()]);
    expect(sweeps).toHaveLength(1);
    expect(await record()).toMatchObject({ completedAt: expect.any(Date) });
    expect(await record()).not.toHaveProperty('claimedUntil');
    await instance('restarted').sweepIfDue();
    expect(sweeps).toHaveLength(1);
    await store.control.updateOne(
      { _id: `sweep:${options.bucket}` },
      { $set: { completedAt: new Date(0) } },
    );
    const overdue = instance('overdue');
    overdue.onApplicationBootstrap();
    try {
      await until(async () => sweeps.includes('overdue'));
    } finally {
      await overdue.onModuleDestroy();
    }
    // A failed sweep records nothing and keeps the claim until it expires.
    await store.control.updateOne(
      { _id: `sweep:${options.bucket}` },
      { $set: { completedAt: new Date(0) } },
    );
    const broken = instance('broken');
    jest
      .spyOn(broken, 'sweepPayloads')
      .mockRejectedValueOnce(new Error('sweep failed'));
    await expect(broken.sweepIfDue()).rejects.toThrow('sweep failed');
    await instance('blocked').sweepIfDue();
    expect(sweeps).not.toContain('blocked');
    expect((await record())!.completedAt).toEqual(new Date(0));
    await store.control.updateOne(
      { _id: `sweep:${options.bucket}` },
      { $set: { claimedUntil: new Date(0) } },
    );
    await instance('retry').sweepIfDue();
    expect(sweeps).toContain('retry');
  });
  it('never creates GridFS indexes at runtime and cleans interrupted uploads', async () => {
    const bucket = `isolated_${randomUUID()}`;
    const isolated = new MongoDlqStore(
      db,
      'isolated_messages',
      'isolated_jobs',
      {
        inlineMaxBytes: 100,
        bucket,
        cleanupIntervalMs: 60000,
        orphanGraceMs: 1,
      },
    );
    const bytes = Buffer.alloc(2000, 42);
    const ref = new mongo.ObjectId().toHexString();
    await isolated.payloads.put('missing-record', bytes, ref);
    expect(await isolated.payloads.files.listIndexes().toArray()).toHaveLength(
      1,
    );
    expect(await isolated.payloads.chunks.listIndexes().toArray()).toHaveLength(
      1,
    );
    const orphan = mongo.ObjectId.createFromTime(1);
    await isolated.payloads.chunks.insertOne({
      files_id: orphan,
      n: 0,
      data: Buffer.from('partial'),
    });
    await wait(20);
    // The frequent pass only fences stale attempts; unreferenced data waits for the sweep.
    await isolated.cleanupPayloads();
    expect(await isolated.payloads.chunks.countDocuments()).toBe(2);
    await isolated.sweepPayloads();
    expect(
      await isolated.payloads.files.countDocuments({
        _id: new mongo.ObjectId(ref),
      }),
    ).toBe(0);
    expect(await isolated.payloads.chunks.countDocuments()).toBe(0);
  });
  it.each(['redriving', 'redriven', 'discarded', 'parked', 'exhausted'])(
    'never overwrites a %s record when a duplicate delivery fails parking',
    async (status) => {
      const input = parseMessage(dlq, {
        content: Buffer.from('raw'),
        properties: {
          messageId: randomUUID(),
          headers: { business: 'x'.repeat(2000) },
        },
        fields: { exchange: '', routingKey: source },
      } as GetMessage);
      await store.park(input);
      await store.messages.updateOne({ _id: input.id }, { $set: { status } });
      const before = await store.messages.findOne({ _id: input.id });
      // A small inline limit would externalize the failure metadata as well.
      const failing = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
        inlineMaxBytes: 100,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: 3_600_000,
      });
      await failing.parkFailure(input, new Error('duplicate failed'));
      await store.parkFailure(input, new Error('duplicate failed'));
      expect(await store.messages.findOne({ _id: input.id })).toEqual(before);
    },
  );
  it('updates a parking_failed record when a later delivery fails for another reason', async () => {
    const input = parseMessage(dlq, {
      content: Buffer.from('raw'),
      properties: { headers: {} },
      fields: { exchange: '', routingKey: source },
    } as GetMessage);
    await store.parkFailure(input, new Error('first'));
    await store.parkFailure(input, new Error('second'));
    expect(await store.get(input.id)).toMatchObject({
      status: 'exhausted',
      parkingError: 'Error: second',
    });
  });
  it.each([
    ['inline', 1048576],
    ['externalized', 100],
  ])(
    'redrives a parking_failed record with its original headers and properties from %s metadata',
    async (_kind, inlineMaxBytes) => {
      store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
        inlineMaxBytes,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: 3_600_000,
      });
      transport = new DlqTransport(store, config);
      manager = new DlqManager(store, transport);
      const headers = {
        business: 'x'.repeat(2000),
        binary: Buffer.from([0, 128, 255]),
      };
      const input = parseMessage(dlq, {
        content: Buffer.from('raw'),
        properties: {
          messageId: randomUUID(),
          contentType: 'application/x-test',
          correlationId: 'corr-1',
          headers,
        },
        fields: { exchange: '', routingKey: source },
      } as GetMessage);
      await store.parkFailure(input, new Error('bad metadata'));
      await manager.redrive(input.id, actor);
      const delivery = (await until(() =>
        channel.get(source, { noAck: true }),
      )) as GetMessage;
      expect(delivery.content).toEqual(Buffer.from('raw'));
      expect(delivery.properties).toMatchObject({
        contentType: 'application/x-test',
        correlationId: 'corr-1',
        headers,
      });
    },
  );
  it.each(['chunk', 'publish'] as const)(
    'removes its own chunks and pending entry at once when the %s write fails',
    async (stage) => {
      store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
        inlineMaxBytes: 100,
        bucket: 'dlq_payloads',
        cleanupIntervalMs: 60000,
        orphanGraceMs: 3_600_000,
      });
      const input = parseMessage(dlq, {
        content: Buffer.alloc(600000, 7),
        properties: { messageId: randomUUID(), headers: {} },
        fields: { exchange: '', routingKey: source },
      } as GetMessage);
      let reference!: mongo.ObjectId;
      const insert = store.payloads.chunks.insertOne.bind(
        store.payloads.chunks,
      );
      jest
        .spyOn(store.payloads.chunks, 'insertOne')
        .mockImplementation(async (chunk: any, options: any) => {
          reference = chunk.files_id;
          if (stage === 'chunk' && chunk.n === 1)
            throw Object.assign(new Error('write failed'), {
              code: 'ECONNRESET',
            });
          return insert(chunk, options);
        });
      const update = store.messages.updateOne.bind(store.messages);
      jest
        .spyOn(store.messages, 'updateOne')
        .mockImplementation(async (filter: any, change: any, options: any) => {
          if (stage === 'publish' && change.$set?.payloadState === 'stored')
            throw Object.assign(new Error('write failed'), {
              code: 'ECONNRESET',
            });
          return update(filter, change, options);
        });
      await expect(store.park(input)).rejects.toThrow('write failed');
      expect(
        (await store.messages.findOne({ _id: input.id }))!.pendingUploads,
      ).toEqual([]);
      expect(
        await store.payloads.chunks.countDocuments({ files_id: reference }),
      ).toBe(0);
      expect(await store.payloads.files.findOne({ _id: reference })).toBeNull();
    },
  );
  it('keeps the payload when the publication applied but its reply was lost', async () => {
    store = new MongoDlqStore(db, 'dlq_messages', 'dlq_jobs', {
      inlineMaxBytes: 100,
      bucket: 'dlq_payloads',
      cleanupIntervalMs: 60000,
      orphanGraceMs: 3_600_000,
    });
    const bytes = Buffer.alloc(2000, 7);
    const input = parseMessage(dlq, {
      content: bytes,
      properties: { messageId: randomUUID(), headers: {} },
      fields: { exchange: '', routingKey: source },
    } as GetMessage);
    const update = store.messages.updateOne.bind(store.messages);
    jest
      .spyOn(store.messages, 'updateOne')
      .mockImplementation(async (filter: any, change: any, options: any) => {
        const result = await update(filter, change, options);
        if (change.$set?.payloadState === 'stored')
          throw Object.assign(new Error('reply lost'), { code: 'ECONNRESET' });
        return result;
      });
    await expect(store.park(input)).rejects.toThrow('reply lost');
    expect(await store.loadPayload((await store.get(input.id))!)).toEqual(
      bytes,
    );
  });
  it('parks a visible minimal record on a permanent persistence error instead of requeueing', async () => {
    const write = jest.spyOn(store.messages, 'updateOne').mockRejectedValueOnce(
      new mongo.MongoServerError({
        message: 'document validation failed',
        code: 121,
      }),
    );
    await transport.start();
    const id = await fail();
    const row = await until(() => store.messages.findOne({ messageId: id }));
    expect(row).toMatchObject({
      status: 'exhausted',
      parkingError: expect.stringContaining('document validation failed'),
      metadataRaw: expect.any(String),
      nextAutoRedriveAt: null,
    });
    expect(JSON.parse(row!.metadataRaw!).headers.business).toBe('kept');
    expect(
      await store.loadPayload(await manager.get(row!._id)),
    ).not.toHaveLength(0);
    await wait(100);
    expect(write).toHaveBeenCalledTimes(2);
  });
  it('delays a transient nack before retrying the delivery', async () => {
    config = { ...config, parkingRetryDelayMs: 150 };
    transport = new DlqTransport(store, config);
    const park = jest
      .spyOn(store, 'park')
      .mockRejectedValueOnce(
        Object.assign(new Error('temporarily offline'), { code: 'ECONNRESET' }),
      );
    await transport.start();
    const started = Date.now();
    const id = await fail();
    await parked(id);
    expect(Date.now() - started).toBeGreaterThanOrEqual(140);
    expect(park).toHaveBeenCalledTimes(2);
  });
  it('pauses a permanently unwritable delivery without losing it or requeueing in a loop', async () => {
    const park = jest
      .spyOn(store, 'park')
      .mockRejectedValue(new Error('permanent rejection'));
    const fallback = jest
      .spyOn(store, 'parkFailure')
      .mockRejectedValue(new Error('fallback rejected'));
    await transport.start();
    const id = await fail();
    await until(async () => fallback.mock.calls.length === 1);
    await wait(200);
    expect(park).toHaveBeenCalledTimes(1);
    expect(fallback).toHaveBeenCalledTimes(1);
    await transport.stop();
    const delivery = await until(() => channel.get(dlq, { noAck: true }));
    expect((delivery as GetMessage).properties.messageId).toBe(id);
  });
  it('parks malformed broker metadata without losing bytes', async () => {
    await transport.start();
    const id = randomUUID();
    channel.sendToQueue(dlq, Buffer.from('malformed metadata'), {
      messageId: id,
      headers: { 'x-death': [null, 'bad', { time: null }] },
    });
    await channel.waitForConfirms();
    const row = await parked(id);
    expect(Buffer.from(row!.payloadRaw!, 'base64').toString()).toBe(
      'malformed metadata',
    );
  });
  it('leases a shared bulk job, renews ownership, and waits for an active message claim', async () => {
    await transport.start();
    const row = await parked(await fail());
    const jobId = 'b'.repeat(64);
    await store.createJob({
      jobId,
      status: 'queued',
      matched: 1,
      done: 0,
      failed: 0,
      ids: [row!._id],
      processed: [],
      actor,
      createdAt: new Date(),
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const publisher = {
      publish: jest.fn(async (message) => {
        await gate;
        await transport.publish(message);
      }),
    };
    const one = new DlqManager(
      store,
      publisher,
      3,
      1,
      undefined,
      undefined,
      120,
    );
    const two = new DlqManager(
      new MongoDlqStore(db),
      publisher,
      3,
      1,
      undefined,
      undefined,
      120,
    );
    try {
      await Promise.all([one.recover(), two.recover()]);
      await until(async () => publisher.publish.mock.calls.length === 1);
      await wait(300);
      await Promise.all([one.recover(), two.recover()]);
      expect(await manager.getJob(jobId)).toMatchObject({
        status: 'running',
        done: 0,
        failed: 0,
      });
      expect(await store.startJob(jobId, 'competitor', 120)).toBe(false);
      release();
      expect(
        await until(
          () => manager.getJob(jobId),
          (job) => job.status === 'completed',
        ),
      ).toMatchObject({ done: 1, failed: 0 });
      expect(publisher.publish).toHaveBeenCalledTimes(1);
    } finally {
      release();
      await one.stop();
      await two.stop();
    }
  });
  it('defers a bulk item owned by a separate manual redrive and records its eventual success', async () => {
    await transport.start();
    const row = await parked(await fail());
    const jobId = 'c'.repeat(64);
    await store.createJob({
      jobId,
      status: 'queued',
      matched: 1,
      done: 0,
      failed: 0,
      ids: [row!._id],
      processed: [],
      actor,
      createdAt: new Date(),
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const publisher = {
      publish: jest.fn(async (message) => {
        await gate;
        await transport.publish(message);
      }),
    };
    const manual = new DlqManager(store, publisher);
    const jobWorker = new DlqManager(store, publisher);
    const redrive = manual.redrive(row!._id, actor);
    try {
      await until(async () => publisher.publish.mock.calls.length === 1);
      await jobWorker.recover();
      await wait(150);
      expect(await manager.getJob(jobId)).toMatchObject({
        status: 'running',
        done: 0,
        failed: 0,
      });
      release();
      await redrive;
      expect(
        await until(
          () => manager.getJob(jobId),
          (job) => job.status === 'completed',
        ),
      ).toMatchObject({ done: 1, failed: 0 });
    } finally {
      release();
      await redrive;
      await manual.stop();
      await jobWorker.stop();
    }
  });
  it('takes over an expired bulk lease and rejects progress from its previous owner', async () => {
    await transport.start();
    const row = await parked(await fail());
    const jobId = '9'.repeat(64);
    await store.createJob({
      jobId,
      status: 'queued',
      matched: 1,
      done: 0,
      failed: 0,
      ids: [row!._id],
      processed: [],
      actor,
      createdAt: new Date(),
    });
    expect(await store.startJob(jobId, 'dead-worker', 20)).toBe(true);
    await wait(30);
    await manager.recover();
    expect(await store.progress(jobId, row!._id, true, 'dead-worker')).toBe(
      false,
    );
    expect(
      await until(
        () => manager.getJob(jobId),
        (job) => job.status === 'completed',
      ),
    ).toMatchObject({ done: 1, failed: 0 });
  });
  it('serves every list/filter shape, bulk shape, summary and background query with configured indexes', async () => {
    const statuses = [
      'parked',
      'redriving',
      'redriven',
      'discarded',
      'exhausted',
    ] as const;
    const base = parseMessage('d0', {
      content: Buffer.from('{}'),
      properties: { headers: {} },
      fields: { exchange: '', routingKey: 's0' },
    } as GetMessage);
    const epoch = Date.parse('2026-01-01T00:00:00Z');
    await store.messages.insertMany(
      Array.from({ length: 1024 }, (_, i) =>
        DlqMapper.toDocument({
          ...base,
          id: i.toString(16).padStart(64, '0'),
          messageId: `event-${i % 8}`,
          deathCount: i + 1,
          dlq: `d${i % 4}`,
          sourceQueue: `s${i % 7}`,
          type: `t${i % 3}`,
          status: statuses[i % 5],
          parkedAt: new Date(epoch + i * 1000),
          nextAutoRedriveAt: i % 2 ? null : new Date(epoch + i * 1000),
        }),
      ),
    );
    const winning = (explain: any) =>
      explain.queryPlanner?.winningPlan ??
      explain.stages?.flatMap((stage: any) =>
        stage.$cursor ? [stage.$cursor.queryPlanner.winningPlan] : [],
      ) ??
      explain;
    function check(explain: any, label: string, sort = true, maxDocs?: number) {
      const plan = JSON.stringify(winning(explain));
      if (
        /"stage":"COLLSCAN"/.test(plan) ||
        (sort && /"stage":"SORT"/.test(plan))
      )
        throw new Error(`${label}: ${plan}`);
      if (
        maxDocs !== undefined &&
        explain.executionStats.totalDocsExamined > maxDocs
      )
        throw new Error(
          `${label}: examined ${explain.executionStats.totalDocsExamined}; ${plan}`,
        );
    }
    const originalFind = store.messages.find.bind(store.messages);
    async function capture(work: () => Promise<unknown>) {
      let captured: any;
      const operations: any[] = [];
      const spy = jest.spyOn(store.messages, 'find').mockImplementation(((
        filter: any,
        options: any,
      ) => {
        captured = { filter, options };
        operations.push(captured);
        return originalFind(filter, options);
      }) as any);
      try {
        await work();
      } finally {
        spy.mockRestore();
      }
      return { ...captured, operations };
    }
    const fields = ['dlq', 'sourceQueue', 'type'];
    const values = ['d0', 's4', 't1'];
    for (let mask = 0; mask < 8; mask++) {
      const optional = Object.fromEntries(
        fields.flatMap((field, bit) =>
          mask & (1 << bit) ? [[field, values[bit]]] : [],
        ),
      );
      for (let dateMask = 0; dateMask < 4; dateMask++) {
        const dates = {
          ...(dateMask & 1
            ? { from: new Date(epoch + 100000).toISOString() }
            : {}),
          ...(dateMask & 2
            ? { to: new Date(epoch + 950000).toISOString() }
            : {}),
        };
        for (const status of [undefined, ...statuses]) {
          const input = {
            ...optional,
            ...(status ? { status } : {}),
            ...dates,
            limit: 10,
          };
          let page: any;
          const op = await capture(async () => {
            page = await manager.list(input);
          });
          check(
            await originalFind(op.filter, op.options)
              .sort({ parkedAt: -1, _id: -1 })
              .limit(11)
              .explain('executionStats'),
            `list ${mask}/${status}`,
            true,
            11,
          );
          if (page.nextCursor) {
            const after = await capture(() =>
              manager.list({ ...input, cursor: page.nextCursor }),
            );
            for (const branch of after.operations)
              check(
                await originalFind(branch.filter, branch.options)
                  .sort({ parkedAt: -1, _id: -1 })
                  .limit(11)
                  .explain('executionStats'),
                `cursor ${mask}/${status}`,
                true,
                11,
              );
          }
        }
        const bulk = await capture(() =>
          store.matching({ ...optional, ...dates }, 11),
        );
        check(
          await originalFind(bulk.filter, bulk.options)
            .sort({ parkedAt: -1, _id: -1 })
            .limit(11)
            .explain('executionStats'),
          `bulk ${mask}`,
          true,
          11,
        );
      }
    }
    let aggregation: any;
    const aggregate = store.messages.aggregate.bind(store.messages);
    const spy = jest.spyOn(store.messages, 'aggregate').mockImplementation(((
      pipeline: any,
      options: any,
    ) => {
      aggregation = { pipeline, options };
      return aggregate(pipeline, options);
    }) as any);
    try {
      await manager.summary();
    } finally {
      spy.mockRestore();
    }
    check(
      await aggregate(aggregation.pipeline, aggregation.options).explain(
        'executionStats',
      ),
      'summary',
      false,
    );
    for (const [label, read] of [
      ['automatic', () => store.autoCandidates(new Date())],
      ['recovery', () => store.recovering()],
    ] as const) {
      const op = await capture(async () => {
        for await (const _message of read()) {
          /* Drain the production query to capture its exact predicate. */
        }
      });
      check(
        await originalFind(op.filter, op.options).explain('executionStats'),
        label,
      );
    }
    check(
      await originalFind({
        messageId: 'event-4',
        sourceQueue: 's4',
        _id: { $ne: 'f'.repeat(64) },
      })
        .sort({ parkedAt: -1, _id: -1 })
        .limit(1)
        .explain('executionStats'),
      'chain tie-breaker',
      true,
      1,
    );
    const jobs = await store.jobs
      .find({ status: { $in: ['queued', 'running'] } })
      .explain('executionStats');
    check(jobs, 'pending jobs');
    for (const [label, filter] of [
      ['stale uploads', { 'pendingUploads.startedAt': { $lt: new Date() } }],
      ['pending upload', { 'pendingUploads.id': 'f'.repeat(24) }],
      [
        'published reference',
        {
          $or: [
            { payloadRef: 'f'.repeat(24) },
            { metadataRef: 'f'.repeat(24) },
          ],
        },
      ],
    ] as const)
      check(
        await originalFind(filter).explain('executionStats'),
        label,
        false,
        0,
      );
    let sweep: any;
    const chunkAggregate = store.payloads.chunks.aggregate.bind(
      store.payloads.chunks,
    );
    const chunkSpy = jest
      .spyOn(store.payloads.chunks, 'aggregate')
      .mockImplementation(((pipeline: any) => {
        sweep = pipeline;
        return chunkAggregate(pipeline);
      }) as any);
    try {
      await store.sweepPayloads();
    } finally {
      chunkSpy.mockRestore();
    }
    // A distinct scan over the chunk index must not fetch any chunk document.
    await store.payloads.chunks.insertMany(
      Array.from({ length: 20 }, (_, n) => ({
        files_id: new mongo.ObjectId(),
        n,
        data: Buffer.from('x'),
      })),
    );
    const sweepPlan: any =
      await chunkAggregate(sweep).explain('executionStats');
    expect(JSON.stringify(sweepPlan)).toContain('DISTINCT_SCAN');
    expect(JSON.stringify(sweepPlan)).not.toMatch(/"totalDocsExamined":[1-9]/);
    await store.payloads.chunks.deleteMany({});
  }, 60000);
  it('parks from a broker DLQ, then drains the DLQ after durable persistence', async () => {
    await transport.start();
    const id = await fail();
    const row = await parked(id);
    expect(row).toMatchObject({
      sourceQueue: source,
      deathReason: 'rejected',
      deathCount: 1,
      payload: { type: 'task' },
    });
    await until(async () => (await channel.checkQueue(dlq)).messageCount === 0);
    expect(await store.messages.countDocuments()).toBe(1);
  });
  it('crash after insert and before ack requeues without loss or duplication', async () => {
    const id = await fail();
    const crashingConnection = await connect(infra.rabbitmq!.uri);
    const crashingChannel = await crashingConnection.createChannel();
    const delivery = await until(() =>
      crashingChannel.get(dlq, { noAck: false }),
    );
    await expect(
      transport.parkDelivery(dlq, delivery as GetMessage, async () => {
        await crashingConnection.close();
        throw new Error('simulated crash before ack');
      }),
    ).rejects.toThrow('simulated crash');
    expect(await store.messages.countDocuments({ messageId: id })).toBe(1);
    await transport.start();
    await until(async () => (await channel.checkQueue(dlq)).messageCount === 0);
    expect(await store.messages.countDocuments({ messageId: id })).toBe(1);
    expect((await parked(id))!.status).toBe('parked');
  });
  it('redrives only to the source queue, preserving payload, business headers and message ID', async () => {
    const exchange = `events-${randomUUID()}`;
    const other = `other-${randomUUID()}`;
    await channel.assertExchange(exchange, 'topic', { durable: false });
    await channel.assertQueue(other, { durable: false });
    await channel.bindQueue(source, exchange, 'task.created');
    await channel.bindQueue(other, exchange, 'task.created');
    try {
      await transport.start();
      const id = await fail();
      const row = await parked(id);
      await store.messages.updateOne(
        { _id: row!._id },
        {
          $set: {
            originalExchange: exchange,
            originalRoutingKeys: ['task.created'],
          },
        },
      );
      expect(await manager.mutate('redrive', [row!._id], actor)).toMatchObject({
        results: [{ status: 'redriven' }],
      });
      const received = await until(() => channel.get(source, { noAck: true }));
      expect((received as GetMessage).properties).toMatchObject({
        messageId: id,
        headers: { business: 'kept', 'x-dlq-redrive-count': 1 },
      });
      expect((received as GetMessage).properties.headers!.binary).toEqual(
        Buffer.from([0, 128, 255]),
      );
      expect((received as GetMessage).content.toString()).toBe(
        row!.payloadRaw
          ? Buffer.from(row!.payloadRaw, 'base64').toString()
          : '',
      );
      expect(await channel.get(other, { noAck: true })).toBe(false);
      expect(await manager.get(row!._id)).toMatchObject({
        status: 'redriven',
        redriveCount: 1,
        resolvedAt: expect.any(Date),
      });
    } finally {
      await channel.deleteQueue(other);
      await channel.deleteExchange(exchange);
    }
  });
  it('startup recovers a redriving record after a crash', async () => {
    await transport.start();
    const row = await parked(await fail());
    await store.transition(
      row!._id,
      'parked',
      'redriving',
      history('redrive', actor),
    );
    await transport.stop();
    transport = new DlqTransport(store, config);
    manager = new DlqManager(store, transport, 3, 1);
    await manager.recover();
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await manager.get(row!._id)).toMatchObject({
      status: 'redriven',
      redriveCount: 1,
    });
  });
  it('periodically recovers a failed publish after grace without restarting', async () => {
    await transport.start();
    manager = new DlqManager(store, transport, 3, 1, {
      intervalMs: 20,
      graceMs: 100,
      leaseMs: 1000,
    });
    await manager.start();
    const row = await parked(await fail());
    const publish = jest
      .spyOn(transport, 'publish')
      .mockRejectedValueOnce(new Error('confirm lost'));
    expect(await manager.mutate('redrive', [row!._id], actor)).toMatchObject({
      results: [{ status: 'failed' }],
    });
    expect(await manager.get(row!._id)).toMatchObject({ status: 'redriving' });
    expect(await channel.get(source, { noAck: true })).toBe(false);
    const recovered = await until(
      () => manager.get(row!._id),
      (message) => message.status === 'redriven',
    );
    expect(publish).toHaveBeenCalledTimes(2);
    expect(
      recovered.history
        .filter((entry) => entry.action.endsWith('_attempt'))
        .map((entry) => entry.action),
    ).toEqual(['redrive_attempt', 'redrive_recovery_attempt']);
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('claims recovery atomically across two workers and does not publish during an active lease', async () => {
    await transport.start();
    const row = await parked(await fail());
    await store.transition(
      row!._id,
      'parked',
      'redriving',
      history('redrive', actor),
    );
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => {
      release = resolve;
    });
    const publisher = {
      publish: jest.fn(async (message) => {
        await blocked;
        await transport.publish(message);
      }),
    };
    const one = new DlqManager(store, publisher);
    const two = new DlqManager(new MongoDlqStore(db), publisher);
    const passes = Promise.all([one.recover(), two.recover()]);
    try {
      await until(async () => publisher.publish.mock.calls.length === 1);
      expect(
        await store.claimRedrive(
          row!._id,
          'redriving',
          new Date(Date.now() + 60000),
          'competing',
          new Date(Date.now() + 60000),
          [history('redrive_recovery_attempt')],
        ),
      ).toBeNull();
      expect(publisher.publish).toHaveBeenCalledTimes(1);
    } finally {
      release();
      await passes;
      await one.stop();
      await two.stop();
    }
    expect(await manager.get(row!._id)).toMatchObject({
      status: 'redriven',
      redriveCount: 1,
    });
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('fences stale claim completion and respects grace after a failed attempt', async () => {
    await transport.start();
    const row = await parked(await fail());
    const id = row!._id;
    await store.claimRedrive(
      id,
      'parked',
      new Date(),
      'old',
      new Date(Date.now() + 1000),
      [history('redrive_attempt')],
    );
    await store.settleRedrive(id, 'old', false);
    expect(
      await store.claimRedrive(
        id,
        'redriving',
        new Date(Date.now() - 30000),
        'too-soon',
        new Date(Date.now() + 1000),
        [history('redrive_recovery_attempt')],
      ),
    ).toBeNull();
    await store.messages.updateOne(
      { _id: id },
      {
        $set: {
          lastRedriveAttemptAt: new Date(0),
          redriveClaim: 'old',
          redriveLeaseUntil: new Date(0),
        },
      },
    );
    expect(
      await store.claimRedrive(
        id,
        'redriving',
        new Date(),
        'new',
        new Date(Date.now() + 1000),
        [history('redrive_recovery_attempt')],
      ),
    ).not.toBeNull();
    await store.settleRedrive(id, 'old', true);
    expect(await manager.get(id)).toMatchObject({
      status: 'redriving',
      redriveClaim: 'new',
      redriveCount: 0,
    });
    await store.settleRedrive(id, 'new', true);
    expect(await manager.get(id)).toMatchObject({
      status: 'redriven',
      redriveCount: 1,
    });
  });
  it('re-death parks a new document with incremented generation and previousId', async () => {
    await transport.start();
    const id = await fail();
    const first = await parked(id);
    await manager.redrive(first!._id, actor);
    const delivery = await until(() => channel.get(source, { noAck: false }));
    channel.nack(delivery as GetMessage, false, false);
    const second = await until(() =>
      store.messages.findOne({ messageId: id, status: 'parked' }),
    );
    expect(second).toMatchObject({
      previousId: first!._id,
      redriveCount: 1,
      deathCount: 2,
    });
    expect(second!._id).not.toBe(first!._id);
    expect(await store.messages.countDocuments({ messageId: id })).toBe(2);
  });
  it('discards without publishing and records actor and note', async () => {
    await transport.start();
    const row = await parked(await fail());
    expect(
      await manager.mutate('discard', [row!._id], actor, 'obsolete'),
    ).toMatchObject({ results: [{ status: 'discarded' }] });
    expect(await manager.get(row!._id)).toMatchObject({
      status: 'discarded',
      resolvedAt: expect.any(Date),
      history: expect.arrayContaining([
        expect.objectContaining({
          action: 'discard',
          actorId: 'admin',
          actorName: 'Admin',
          note: 'obsolete',
        }),
      ]),
    });
    expect(await channel.get(source, { noAck: true })).toBe(false);
    expect(await manager.mutate('redrive', [row!._id], actor)).toMatchObject({
      results: [{ error: { statusCode: 409, code: 'INVALID_STATUS' } }],
    });
  });
  it('runs capped background jobs in batches and reports exact progress', async () => {
    await transport.start();
    for (let i = 0; i < 3; i++) await parked(await fail());
    const job = await manager.createJob({ dlq }, actor);
    expect(job.matched).toBe(3);
    expect(
      await until(
        () => manager.getJob(job.jobId),
        (job) => job.status === 'completed',
      ),
    ).toMatchObject({
      matched: 3,
      done: 3,
      failed: 0,
      startedAt: expect.any(Date),
      finishedAt: expect.any(Date),
    });
    for (let i = 0; i < 3; i++)
      expect(await channel.get(source, { noAck: true })).not.toBe(false);
  });
  it('rejects jobs beyond the cap with 422 and keeps all messages parked', async () => {
    await transport.start();
    for (let i = 0; i < 4; i++) await parked(await fail());
    await expect(manager.createJob({ dlq }, actor)).rejects.toMatchObject({
      statusCode: 422,
    });
    expect(await store.messages.countDocuments({ status: 'parked' })).toBe(4);
  });
  it('resumes persisted job progress after restart without recounting completed items', async () => {
    await transport.start();
    const one = await parked(await fail());
    const two = await parked(await fail());
    await manager.redrive(one!._id, actor);
    await channel.get(source, { noAck: true });
    const jobId = 'e'.repeat(64);
    await store.createJob({
      jobId,
      status: 'running',
      matched: 2,
      done: 1,
      failed: 0,
      ids: [one!._id, two!._id],
      processed: [one!._id],
      actor,
      createdAt: new Date(),
      startedAt: new Date(),
    });
    await manager.recover();
    expect(
      await until(
        () => manager.getJob(jobId),
        (job) => job.status === 'completed',
      ),
    ).toMatchObject({ matched: 2, done: 2, failed: 0 });
    expect(await channel.get(source, { noAck: true })).not.toBe(false);
    expect(await channel.get(source, { noAck: true })).toBe(false);
  });
  it('counts a conflicting bulk item as failed and still completes the job', async () => {
    await transport.start();
    const row = await parked(await fail());
    await manager.mutate('discard', [row!._id], actor);
    const jobId = 'd'.repeat(64);
    await store.createJob({
      jobId,
      status: 'queued',
      matched: 1,
      done: 0,
      failed: 0,
      ids: [row!._id],
      processed: [],
      actor,
      createdAt: new Date(),
    });
    await manager.recover();
    expect(
      await until(
        () => manager.getJob(jobId),
        (job) => job.status === 'completed',
      ),
    ).toMatchObject({ matched: 1, done: 0, failed: 1 });
  });
  it('uses stable keyset pages without totals and rejects cursor/filter mismatch', async () => {
    await transport.start();
    for (let i = 0; i < 3; i++) await parked(await fail());
    const first = await manager.list({ limit: '2' });
    const second = await manager.list({ limit: 2, cursor: first.nextCursor });
    expect(first.items).toHaveLength(2);
    expect(second.items).toHaveLength(1);
    expect(second.nextCursor).toBeNull();
    expect(
      new Set([...first.items, ...second.items].map((item) => item.id)).size,
    ).toBe(3);
    await expect(
      manager.list({ limit: 2, dlq: 'different', cursor: first.nextCursor }),
    ).rejects.toMatchObject({ statusCode: 422 });
    expect(await manager.summary()).toMatchObject([
      {
        dlq,
        sourceQueue: source,
        parked: 3,
        redriving: 0,
        oldestParkedAt: expect.any(Date),
      },
    ]);
    await expect(manager.get('f'.repeat(64))).rejects.toMatchObject({
      statusCode: 404,
    });
  });
  it('discovers and consumes a DLQ created after startup through Management API', async () => {
    const rabbit = infra.rabbitmq!;
    config = resolveConfig({
      RABBITMQ_URI: rabbit.uri,
      RABBITMQ_MANAGEMENT_URL: rabbit.managementUrl,
      RABBITMQ_MANAGEMENT_USER: rabbit.user,
      RABBITMQ_MANAGEMENT_PASSWORD: rabbit.password,
      RABBITMQ_VHOST: rabbit.vhost,
      DLQ_DISCOVERY_INTERVAL: '100',
    });
    transport = new DlqTransport(store, config);
    manager = new DlqManager(store, transport, 3, 1);
    await transport.start();
    const late = `late-${randomUUID()}.dlq`;
    await channel.assertQueue(late, { durable: true });
    try {
      channel.sendToQueue(late, Buffer.from('late'), {
        messageId: randomUUID(),
      });
      await channel.waitForConfirms();
      expect(
        await until(() => store.messages.findOne({ dlq: late })),
      ).toMatchObject({ dlq: late, status: 'parked' });
    } finally {
      await channel.deleteQueue(late);
    }
  });
  it('leaves an unroutable redrive recoverable instead of falsely resolving it', async () => {
    await transport.start();
    const row = await parked(await fail());
    await channel.deleteQueue(source);
    expect(await manager.mutate('redrive', [row!._id], actor)).toMatchObject({
      results: [{ error: { statusCode: 503 } }],
    });
    expect(await manager.get(row!._id)).toMatchObject({ status: 'redriving' });
  });
  it('boots Nest TCP, handles gateway actor and validation, registers seven prefixed patterns, and creates no indexes', async () => {
    async function freePort() {
      const server = createServer();
      await new Promise<void>((resolve) =>
        server.listen(0, '127.0.0.1', resolve),
      );
      const port = (server.address() as { port: number }).port;
      await new Promise<void>((resolve) => server.close(() => resolve()));
      return port;
    }
    const port = await freePort();
    const healthPort = await freePort();
    let registration: any;
    const registry = createHttpServer((request, response) => {
      let body = '';
      request.on('data', (chunk) => {
        body += chunk;
      });
      request.on('end', () => {
        if (request.method === 'PUT') registration = JSON.parse(body);
        response.setHeader('content-type', 'application/json');
        response.end(
          JSON.stringify({ status: 'created', heartbeatIntervalMs: 60000 }),
        );
      });
    });
    await new Promise<void>((resolve) =>
      registry.listen(0, '127.0.0.1', resolve),
    );
    const registryPort = (registry.address() as { port: number }).port;
    const override = {
      MONGODB_URI: infra.mongo!.uri,
      RABBITMQ_URI: infra.rabbitmq!.uri,
      DLQ_QUEUES: dlq,
      DLQ_RPC_PREFIX: 'ops',
      DLQ_HOST: '127.0.0.1',
      PORT: String(port),
      HEALTH_PORT: String(healthPort),
      HEALTH_HOST: '127.0.0.1',
      REGISTRY_URL: `http://127.0.0.1:${registryPort}`,
      SERVICE_ADVERTISE_HOST: '127.0.0.1',
    };
    const previous = Object.fromEntries(
      Object.keys(override).map((key) => [key, process.env[key]]),
    );
    Object.assign(process.env, override);
    const app = await NestFactory.create(await AppModule.forRoot(), {
      logger: false,
      abortOnError: false,
    });
    const rpc = ClientProxyFactory.create({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port },
    });
    try {
      app.connectMicroservice({
        transport: Transport.TCP,
        options: { host: '127.0.0.1', port },
      });
      await app.init();
      await app.startAllMicroservices();
      await rpc.connect();
      const call = (pattern: string, data: Record<string, unknown> = {}) =>
        firstValueFrom(
          rpc
            .send(pattern, {
              user: { sub: 'admin', iss: 'integration' },
              requestId: 'rpc-test',
              ...data,
            })
            .pipe(timeout(5000)),
        );
      expect(await call('ops.summary')).toEqual([]);
      expect(await call('ops.messages.list', {})).toEqual({
        items: [],
        nextCursor: null,
      });
      await expect(
        call('ops.messages.get', { id: 'f'.repeat(64) }),
      ).rejects.toMatchObject({ statusCode: 404 });
      await expect(
        call('ops.messages.redrive', { ids: Array(101).fill('a'.repeat(64)) }),
      ).rejects.toMatchObject({ statusCode: 422 });
      await expect(
        call('ops.messages.list', { unexpected: true }),
      ).rejects.toMatchObject({ statusCode: 422 });
      await expect(
        call('ops.summary', { user: undefined }),
      ).rejects.toMatchObject({ statusCode: 401 });
      const row = await parked(await fail());
      expect(
        await call('ops.messages.discard', {
          ids: [row!._id],
          note: 'RPC discard',
        }),
      ).toMatchObject({ results: [{ status: 'discarded' }] });
      expect(await call('ops.messages.get', { id: row!._id })).toMatchObject({
        history: expect.arrayContaining([
          expect.objectContaining({ actorId: 'admin', note: 'RPC discard' }),
        ]),
      });
      await expect(
        call('ops.messages.redrive', { ids: [row!._id] }),
      ).resolves.toMatchObject({
        results: [{ error: { statusCode: 409, code: 'INVALID_STATUS' } }],
      });
      await until(async () => registration);
      expect(registration.patterns.sort()).toEqual(
        [
          'ops.summary',
          'ops.messages.list',
          'ops.messages.get',
          'ops.messages.redrive',
          'ops.messages.discard',
          'ops.jobs.redrive',
          'ops.jobs.get',
        ].sort(),
      );
      expect(
        (await fetch(`http://127.0.0.1:${healthPort}/health/ready`)).status,
      ).toBe(200);
      expect(await store.messages.listIndexes().toArray()).toHaveLength(
        indexDefinitions.filter((index) => index.collection === 'dlq_messages')
          .length + 1,
      );
    } finally {
      await rpc.close();
      await app.close();
      await new Promise<void>((resolve) => registry.close(() => resolve()));
      for (const [key, value] of Object.entries(previous)) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
    }
  });
});
