import { mongo } from 'mongoose';
import {
  computeFilterHash,
  decodeCursor,
  defineListSpec,
  encodeCursor,
  PaginationError,
} from '@lib-infrastructure/pagination';
import {
  DlqStore,
  type Filter,
  type ListInput,
  type StoredJob,
} from '../../application/ports';
import { invalid } from '../../application/validation';
import {
  DlqError,
  type History,
  type ParkedMessage,
} from '../../domain/message';
import { DlqMapper, DlqMessageEntity, DlqJobEntity } from './dlq.entity';
import { GridFsPayloads } from './gridfs-payloads';
import { isTransient } from './transient-error';

const spec = defineListSpec({
  name: 'dlq.messages',
  sortable: { parkedAt: { field: 'parkedAt', type: 'date' } },
  defaultSort: { by: 'parkedAt', order: 'desc' },
  limit: { default: 25, max: 100 },
});
function query(filter: Filter): Record<string, any> {
  const result: Record<string, any> = {};
  for (const key of ['dlq', 'sourceQueue', 'type', 'status'] as const)
    if (filter[key] !== undefined) result[key] = filter[key];
  if (filter.from || filter.to)
    result.parkedAt = {
      ...(filter.from ? { $gte: new Date(filter.from) } : {}),
      ...(filter.to ? { $lte: new Date(filter.to) } : {}),
    };
  return result;
}
export class MongoDlqStore extends DlqStore {
  readonly messages: mongo.Collection<DlqMessageEntity>;
  readonly jobs: mongo.Collection<DlqJobEntity>;
  readonly payloads: GridFsPayloads;
  private cleanupTimer?: NodeJS.Timeout;
  private cleanupPass?: Promise<void>;
  private sweepPass?: Promise<void>;
  readonly control: mongo.Collection<{
    _id: string;
    completedAt?: Date;
    claimedUntil?: Date;
  }>;
  constructor(
    db: mongo.Db,
    messages = 'dlq_messages',
    jobs = 'dlq_jobs',
    private payloadOptions: {
      inlineMaxBytes: number;
      bucket: string;
      cleanupIntervalMs: number;
      orphanGraceMs: number;
      sweepIntervalMs?: number;
    } = {
      inlineMaxBytes: 1048576,
      bucket: 'dlq_payloads',
      cleanupIntervalMs: 60000,
      orphanGraceMs: 3600000,
    },
  ) {
    super();
    this.messages = db.collection(messages, { promoteBuffers: true });
    this.jobs = db.collection(jobs);
    this.control = db.collection('dlq_control');
    this.payloads = new GridFsPayloads(db, payloadOptions.bucket);
  }
  onApplicationBootstrap() {
    const sweep = () =>
      void this.sweepIfDue().catch(() =>
        console.warn('DLQ payload sweep failed; retrying later'),
      );
    sweep();
    this.cleanupTimer = setInterval(() => {
      void this.cleanupPayloads().catch(() =>
        console.warn('DLQ payload cleanup failed; retrying next interval'),
      );
      sweep();
    }, this.payloadOptions.cleanupIntervalMs);
    this.cleanupTimer.unref();
  }
  async onModuleDestroy() {
    clearInterval(this.cleanupTimer);
    await Promise.all([this.cleanupPass, this.sweepPass]);
  }
  cleanupPayloads() {
    if (!this.cleanupPass)
      this.cleanupPass = this.payloads
        .fenceStale(this.messages, this.payloadOptions.orphanGraceMs)
        .finally(() => {
          this.cleanupPass = undefined;
        });
    return this.cleanupPass;
  }
  sweepPayloads() {
    return this.payloads.sweep(
      this.messages,
      this.payloadOptions.orphanGraceMs,
    );
  }
  sweepIfDue() {
    if (!this.sweepPass)
      this.sweepPass = this.claimAndSweep().finally(() => {
        this.sweepPass = undefined;
      });
    return this.sweepPass;
  }
  // The last completed sweep is persisted, so restarts neither postpone nor repeat it.
  private async claimAndSweep(): Promise<void> {
    const _id = `sweep:${this.payloadOptions.bucket}`;
    const durable = { writeConcern: { w: 'majority' as const, j: true } };
    const now = Date.now();
    const interval = this.payloadOptions.sweepIntervalMs ?? 86_400_000;
    try {
      // The claim expires, so a crashed or failed sweep is retried after an hour.
      await this.control.updateOne(
        {
          _id,
          completedAt: { $not: { $gt: new Date(now - interval) } },
          claimedUntil: { $not: { $gt: new Date(now) } },
        },
        { $set: { claimedUntil: new Date(now + 3_600_000) } },
        { upsert: true, ...durable },
      );
    } catch (error) {
      // The upsert collides when the record exists but is not due or is claimed.
      if ((error as { code?: number }).code === 11000) return;
      throw error;
    }
    await this.sweepPayloads();
    await this.control.updateOne(
      { _id },
      { $set: { completedAt: new Date() }, $unset: { claimedUntil: '' } },
      durable,
    );
  }
  loadPayload(message: ParkedMessage): Promise<Buffer> {
    if (
      message.payloadState === 'uploading' ||
      message.metadataState === 'uploading' ||
      (message.payloadRef && message.payloadState !== 'stored') ||
      (message.metadataRef && message.metadataState !== 'stored')
    )
      return Promise.reject(
        new DlqError(
          409,
          'PAYLOAD_NOT_READY',
          'DLQ payload upload is not complete',
        ),
      );
    if (message.payloadRef) return this.payloads.read(message.payloadRef);
    if (typeof message.payloadRaw !== 'string')
      return Promise.reject(new Error('DLQ payload unavailable'));
    return Promise.resolve(Buffer.from(message.payloadRaw, 'base64'));
  }
  private async parkDocument(
    message: ParkedMessage,
    metadataRaw?: string,
  ): Promise<void> {
    const bytes =
      typeof message.payloadRaw === 'string'
        ? Buffer.from(message.payloadRaw, 'base64')
        : await this.loadPayload(message);
    const candidate = { ...message };
    if (
      bytes.length > this.payloadOptions.inlineMaxBytes ||
      mongo.BSON.calculateObjectSize(DlqMapper.toDocument(message)) >
        12 * 1024 * 1024
    ) {
      delete candidate.payloadRaw;
      delete candidate.payload;
      candidate.payloadState = 'uploading';
      candidate.payloadSize = bytes.length;
      candidate.payloadPreview = bytes.subarray(0, 1024).toString('utf8');
    }
    let metadataBytes =
      metadataRaw === undefined ? undefined : Buffer.from(metadataRaw);
    if (
      metadataBytes &&
      metadataBytes.length > this.payloadOptions.inlineMaxBytes
    ) {
      candidate.metadataState = 'uploading';
      delete candidate.metadataRaw;
    } else if (metadataRaw !== undefined) candidate.metadataRaw = metadataRaw;
    // The record is durable before any upload; a ref appears only when an upload is published.
    await this.persist(candidate);
    let stored = await this.get(message.id);
    if (!stored)
      throw Object.assign(new Error('Parking reservation disappeared'), {
        code: 'ECONNRESET',
      });
    // A duplicate that failed to park may only touch a record that is itself failed or still incomplete.
    const replaceable = {
      status: { $in: ['parked', 'exhausted'] },
      $or: [
        { parkingError: { $exists: true } },
        { payloadState: 'uploading' as const },
        { metadataState: 'uploading' as const },
      ],
    };
    if (
      message.parkingError &&
      !(
        ['parked', 'exhausted'].includes(stored.status) &&
        (stored.parkingError ||
          stored.payloadState === 'uploading' ||
          stored.metadataState === 'uploading')
      )
    )
      return;
    if (message.parkingError && stored.parkingError !== message.parkingError) {
      await this.messages.updateOne(
        { _id: message.id, ...replaceable },
        {
          $set: {
            parkingError: message.parkingError,
            lastError: message.lastError,
            headers: {},
            properties: {},
            status: 'exhausted',
            nextAutoRedriveAt: null,
            ...(candidate.metadataRaw !== undefined
              ? { metadataRaw: candidate.metadataRaw }
              : {}),
          },
          $unset: { payload: '' },
        },
        { writeConcern: { w: 'majority', j: true } },
      );
    }
    if (candidate.metadataState && !stored.metadataState) {
      await this.messages.updateOne(
        {
          _id: message.id,
          metadataState: { $exists: false },
          ...replaceable,
        },
        { $set: { metadataState: 'uploading' } },
        { writeConcern: { w: 'majority', j: true } },
      );
      stored = (await this.get(message.id))!;
    }
    if (stored.payloadState === 'uploading')
      await this.upload(message.id, 'payload', bytes);
    if (stored.metadataState === 'uploading') {
      if (!metadataBytes)
        metadataBytes = Buffer.from(
          JSON.stringify(
            { headers: message.headers, properties: message.properties },
            (_key, value) =>
              typeof value === 'bigint' ? String(value) : value,
          ),
        );
      await this.upload(message.id, 'metadata', metadataBytes);
    }
    const finished = await this.get(message.id);
    if (
      !finished ||
      finished.payloadState === 'uploading' ||
      finished.metadataState === 'uploading'
    )
      throw Object.assign(new Error('Parking upload interrupted'), {
        code: 'ECONNRESET',
      });
  }
  // Fenced publication: the ref and its 'stored' state are written together, only while this attempt's entry survives.
  private async upload(
    _id: string,
    field: 'payload' | 'metadata',
    bytes: Buffer,
  ): Promise<void> {
    const id = new mongo.ObjectId().toHexString();
    const durable = { writeConcern: { w: 'majority' as const, j: true } };
    let publishing = false;
    try {
      const reserved = await this.messages.updateOne(
        { _id },
        { $push: { pendingUploads: { id, startedAt: new Date() } } },
        durable,
      );
      if (!reserved.matchedCount) return;
      await this.payloads.put(_id, bytes, id);
      publishing = true;
      const published = await this.messages.updateOne(
        { _id, 'pendingUploads.id': id, [`${field}State`]: { $ne: 'stored' } },
        {
          $set: { [`${field}Ref`]: id, [`${field}State`]: 'stored' },
          $pull: { pendingUploads: { id } },
        },
        durable,
      );
      if (published.matchedCount) return;
      publishing = false;
    } catch (error) {
      // Best effort; the stale-entry fence and the sweep remain the backstop.
      await this.abandon(_id, id, publishing).catch(() => undefined);
      throw error;
    }
    await this.abandon(_id, id, false);
  }
  private async abandon(_id: string, id: string, mayBePublished: boolean) {
    const pull = () =>
      this.messages.updateOne(
        { _id, 'pendingUploads.id': id },
        { $pull: { pendingUploads: { id } } },
        { writeConcern: { w: 'majority', j: true } },
      );
    // A lost publish reply is ambiguous: delete only after fencing proves it never applied.
    if (mayBePublished && !(await pull()).modifiedCount) return;
    await this.payloads.remove(id);
    await pull();
  }
  async parkFailure(message: ParkedMessage, error: unknown) {
    const reason =
      `${(error as Error)?.name ?? 'Error'}: ${(error as Error)?.message ?? 'Parking failed'}`.slice(
        0,
        2048,
      );
    const raw = JSON.stringify(
      { headers: message.headers, properties: message.properties },
      (_key, value) => (typeof value === 'bigint' ? String(value) : value),
    );
    await this.parkDocument(
      {
        ...message,
        payload: undefined,
        headers: {},
        properties: {},
        parkingError: reason,
        lastError: reason,
        status: 'exhausted',
        nextAutoRedriveAt: null,
        history: [
          ...message.history,
          { action: 'parking_failed', at: new Date(), note: reason },
        ],
      },
      raw,
    );
  }
  async park(message: ParkedMessage) {
    try {
      await this.parkDocument(message);
    } catch (error) {
      if (isTransient(error)) throw error;
      await this.parkFailure(message, error);
    }
  }
  private async persist(message: ParkedMessage) {
    try {
      await this.messages.updateOne(
        { _id: message.id },
        { $setOnInsert: DlqMapper.toDocument(message) },
        {
          upsert: true,
          ignoreUndefined: true,
          writeConcern: { w: 'majority', j: true },
        },
      );
    } catch (error) {
      if (
        (error as { code?: number }).code !== 11000 ||
        !(await this.messages.findOne({ _id: message.id }))
      )
        throw error;
    }
  }
  async get(id: string) {
    const row = await this.messages.findOne({ _id: id });
    return row ? DlqMapper.toDomain(row) : null;
  }
  async previous(message: ParkedMessage) {
    if (!message.messageId) return undefined;
    const row = await this.messages.findOne(
      {
        sourceQueue: message.sourceQueue,
        messageId: message.messageId,
        _id: { $ne: message.id },
      },
      { sort: { parkedAt: -1, _id: -1 } },
    );
    return row ? DlqMapper.toDomain(row) : undefined;
  }
  async transition(
    id: string,
    from: string,
    to: string,
    entry: History,
    extra = {},
  ) {
    const row = await this.messages.findOneAndUpdate(
      { _id: id, status: from },
      { $set: { status: to, ...extra }, $push: { history: entry } },
      { returnDocument: 'after', writeConcern: { w: 'majority', j: true } },
    );
    return row ? DlqMapper.toDomain(row) : null;
  }
  async list(input: ListInput) {
    const { limit = 25, cursor, ...filter } = input;
    const hash = computeFilterHash(filter);
    let boundary: { value: unknown; id: string } | undefined;
    if (cursor !== undefined) {
      try {
        const decoded = decodeCursor(cursor, {
          spec,
          sort: 'parkedAt',
          order: 'desc',
          filterHash: hash,
        });
        if (decoded.direction !== 'after' || !/^[a-f0-9]{64}$/.test(decoded.id))
          invalid('Invalid cursor boundary');
        boundary = { value: decoded.value, id: decoded.id };
      } catch (error) {
        if (error instanceof PaginationError) invalid('Invalid cursor');
        throw error;
      }
    }
    const read = (seek: Record<string, any>, count: number) =>
      this.messages
        .find(
          { $and: [query(filter), seek] },
          {
            projection: {
              dlq: 1,
              sourceQueue: 1,
              type: 1,
              messageId: 1,
              status: 1,
              deathReason: 1,
              lastError: 1,
              deathCount: 1,
              redriveCount: 1,
              autoRedriveCount: 1,
              nextAutoRedriveAt: 1,
              parkedAt: 1,
            },
          },
        )
        .sort({ parkedAt: -1, _id: -1 })
        .limit(count)
        .toArray();
    // Split the lexicographic seek so MongoDB bounds both branches instead of filtering an entire date range.
    const rows = boundary
      ? await read(
          { parkedAt: boundary.value, _id: { $lt: boundary.id } },
          limit + 1,
        )
      : await read({}, limit + 1);
    if (boundary && rows.length < limit + 1)
      rows.push(
        ...(await read(
          { parkedAt: { $lt: boundary.value } },
          limit + 1 - rows.length,
        )),
      );
    const page = rows.slice(0, limit);
    const last = page.at(-1);
    return {
      items: page.map(DlqMapper.toDomain),
      nextCursor:
        rows.length > limit && last
          ? encodeCursor({
              spec,
              sort: 'parkedAt',
              order: 'desc',
              direction: 'after',
              value: last.parkedAt,
              id: last._id,
              filterHash: hash,
            })
          : null,
    };
  }
  async summary(indexed = false) {
    const query = this.messages
      .aggregate([
        { $match: { status: { $in: ['parked', 'redriving', 'exhausted'] } } },
        {
          $group: {
            _id: { dlq: '$dlq', sourceQueue: '$sourceQueue' },
            parked: { $sum: { $cond: [{ $eq: ['$status', 'parked'] }, 1, 0] } },
            exhausted: {
              $sum: { $cond: [{ $eq: ['$status', 'exhausted'] }, 1, 0] },
            },
            redriving: {
              $sum: { $cond: [{ $eq: ['$status', 'redriving'] }, 1, 0] },
            },
            oldestParkedAt: {
              $min: {
                $cond: [{ $eq: ['$status', 'parked'] }, '$parkedAt', null],
              },
            },
          },
        },
        {
          $project: {
            _id: 0,
            dlq: '$_id.dlq',
            sourceQueue: '$_id.sourceQueue',
            parked: 1,
            redriving: 1,
            exhausted: 1,
            oldestParkedAt: 1,
          },
        },
        { $sort: { dlq: 1, sourceQueue: 1 } },
      ], indexed ? { hint: 'dlq_summary_active', maxTimeMS: 2000 } : undefined);
    return query.toArray();
  }
  async *autoCandidates(now: Date) {
    for await (const row of this.messages.find({
      status: 'parked',
      $or: [{ nextAutoRedriveAt: { $lte: now } }, { nextAutoRedriveAt: null }],
    }))
      yield DlqMapper.toDomain(row);
  }
  async *recovering() {
    for await (const row of this.messages.find({ status: 'redriving' }))
      yield DlqMapper.toDomain(row);
  }
  async claimRedrive(
    id: string,
    from: string,
    before: Date,
    token: string,
    leaseUntil: Date,
    entries: History[],
    automaticLimit?: number,
  ) {
    const automatic = automaticLimit !== undefined;
    const now = new Date();
    const eligibility =
      from !== 'redriving'
        ? {}
        : {
            $and: [
              {
                $or: [
                  { lastRedriveAttemptAt: { $lte: before } },
                  { lastRedriveAttemptAt: { $exists: false } },
                ],
              },
              {
                $or: [
                  { redriveLeaseUntil: { $lte: now } },
                  { redriveLeaseUntil: { $exists: false } },
                ],
              },
            ],
          };
    const row = await this.messages.findOneAndUpdate(
      {
        _id: id,
        status: from,
        $nor: [{ payloadState: 'uploading' }, { metadataState: 'uploading' }],
        ...eligibility,
        ...(automatic
          ? {
              nextAutoRedriveAt: { $lte: now },
              $or: [
                { autoRedriveCount: { $lt: automaticLimit } },
                { autoRedriveCount: { $exists: false } },
              ],
            }
          : {}),
      },
      {
        $set: {
          status: 'redriving',
          nextAutoRedriveAt: null,
          lastRedriveAttemptAt: now,
          redriveClaim: token,
          redriveLeaseUntil: leaseUntil,
        },
        $push: { history: { $each: entries } },
        ...(automatic ? { $inc: { autoRedriveCount: 1 } } : {}),
      },
      { returnDocument: 'after', writeConcern: { w: 'majority', j: true } },
    );
    return row ? DlqMapper.toDomain(row) : null;
  }
  async settleRedrive(id: string, token: string, succeeded: boolean) {
    await this.messages.updateOne(
      { _id: id, status: 'redriving', redriveClaim: token },
      {
        $unset: { redriveClaim: '', redriveLeaseUntil: '' },
        ...(succeeded
          ? {
              $set: { status: 'redriven', resolvedAt: new Date() },
              $inc: { redriveCount: 1 },
              $push: { history: { action: 'redriven', at: new Date() } },
            }
          : {}),
      },
      { writeConcern: { w: 'majority', j: true } },
    );
  }
  async matching(filter: Filter, max: number) {
    return (
      await this.messages
        .find(
          { ...query(filter), status: { $in: ['parked', 'exhausted'] } },
          { projection: { _id: 1 } },
        )
        .sort({ parkedAt: -1, _id: -1 })
        .limit(max)
        .toArray()
    ).map((row) => row._id as string);
  }
  async createJob(job: StoredJob) {
    const { jobId, ...rest } = job;
    await this.jobs.insertOne(
      { _id: jobId, ...rest },
      { writeConcern: { w: 'majority', j: true } },
    );
  }
  async getJob(id: string) {
    const row = await this.jobs.findOne({ _id: id });
    if (!row) return null;
    const { _id, ...rest } = row;
    return { jobId: _id, ...rest } as StoredJob;
  }
  async pendingJobs() {
    const rows = await this.jobs
      .find({ status: { $in: ['queued', 'running'] } })
      .toArray();
    return rows.map(
      ({ _id, ...rest }) => ({ jobId: _id, ...rest }) as StoredJob,
    );
  }
  async startJob(id: string, owner: string, leaseMs: number): Promise<boolean> {
    const now = new Date();
    const row = await this.jobs.findOneAndUpdate(
      {
        _id: id,
        status: { $in: ['queued', 'running'] },
        $or: [
          { leaseUntil: { $lte: now } },
          { leaseUntil: { $exists: false } },
        ],
      },
      [
        {
          $set: {
            status: 'running',
            leaseOwner: owner,
            leaseUntil: new Date(now.getTime() + leaseMs),
            startedAt: { $ifNull: ['$startedAt', '$$NOW'] },
          },
        },
      ],
      { returnDocument: 'after', writeConcern: { w: 'majority', j: true } },
    );
    return !!row;
  }
  async renewJob(id: string, owner: string, leaseMs: number): Promise<boolean> {
    const now = new Date();
    return (
      (
        await this.jobs.updateOne(
          {
            _id: id,
            status: 'running',
            leaseOwner: owner,
            leaseUntil: { $gt: now },
          },
          { $set: { leaseUntil: new Date(now.getTime() + leaseMs) } },
          { writeConcern: { w: 'majority', j: true } },
        )
      ).matchedCount === 1
    );
  }
  async releaseJob(id: string, owner: string) {
    await this.jobs.updateOne(
      { _id: id, leaseOwner: owner },
      { $unset: { leaseOwner: '', leaseUntil: '' } },
    );
  }
  async progress(
    id: string,
    messageId: string,
    failed: boolean,
    owner: string,
  ): Promise<boolean> {
    const result = await this.jobs.updateOne(
      {
        _id: id,
        status: 'running',
        leaseOwner: owner,
        leaseUntil: { $gt: new Date() },
        processed: { $ne: messageId },
      },
      {
        $push: { processed: messageId },
        $inc: { [failed ? 'failed' : 'done']: 1 },
      },
      { writeConcern: { w: 'majority', j: true } },
    );
    return result.matchedCount === 1;
  }
  async finishJob(id: string, owner: string) {
    await this.jobs.updateOne(
      {
        _id: id,
        status: 'running',
        leaseOwner: owner,
        leaseUntil: { $gt: new Date() },
        $expr: { $eq: [{ $add: ['$done', '$failed'] }, '$matched'] },
      },
      {
        $set: { status: 'completed', finishedAt: new Date() },
        $unset: { leaseOwner: '', leaseUntil: '' },
      },
      { writeConcern: { w: 'majority', j: true } },
    );
  }
}
