import { randomBytes } from 'node:crypto';
import {
  AUTO_REDRIVE_ACTOR,
  DEFAULT_AUTO_REDRIVE,
  scheduleAutoRedrive,
  type AutoRedrivePolicy,
} from '../domain/auto-redrive';
import {
  DlqError,
  history,
  requireParked,
  type Actor,
  type ParkedMessage,
} from '../domain/message';
import {
  DlqStore,
  RedrivePublisher,
  type Filter,
  type Job,
  type StoredJob,
} from './ports';
import { filterInput, identifier, ids, invalid } from './validation';

export class DlqManager {
  private jobs = new Map<string, Promise<void>>();
  private stopping = false;
  private recoveryTimer?: NodeJS.Timeout;
  private recoveryPass?: Promise<void>;
  private autoTimer?: NodeJS.Timeout;
  private autoPass?: Promise<void>;
  constructor(
    readonly store: DlqStore,
    private publisher: RedrivePublisher,
    private maxJob = 1000,
    private batchSize = 25,
    private recovery = { intervalMs: 60_000, graceMs: 30_000, leaseMs: 41_000 },
    private autoPolicy: AutoRedrivePolicy = DEFAULT_AUTO_REDRIVE,
    private jobLeaseMs = 30000,
  ) {}
  async get(id: string) {
    const message = await this.store.get(identifier(id));
    if (!message) throw new DlqError(404, 'NOT_FOUND', 'Message not found');
    const detail = { ...message };
    if (message.payloadState)
      detail.payloadRaw = (await this.store.loadPayload(message)).toString(
        'base64',
      );
    if (message.metadataState)
      detail.metadataRaw = (
        await this.store.loadPayload({
          ...message,
          payloadRef: message.metadataRef,
          payloadState: message.metadataState,
        })
      ).toString('utf8');
    return detail;
  }
  list(input: unknown) {
    return this.store.list(filterInput(input, true));
  }
  summary() {
    return this.store.summary();
  }
  async redrive(id: string, actor?: Actor) {
    const current = await this.get(id);
    requireParked(current.status);
    const message = await this.claim(id, current.status, actor);
    if (!message)
      throw new DlqError(409, 'INVALID_STATUS', 'Message status changed');
    await this.completeRedrive(message);
    return 'redriven';
  }
  private async completeRedrive(message: ParkedMessage) {
    // Keep redriving after any uncertain publish; startup retries at least once.
    try {
      await this.publisher.publish(message);
    } catch (error) {
      await this.store.settleRedrive(message.id, message.redriveClaim!, false);
      throw error;
    }
    await this.store.settleRedrive(message.id, message.redriveClaim!, true);
  }
  private claim(
    id: string,
    from = 'redriving',
    actor?: Actor,
    automatic = false,
  ) {
    const now = Date.now();
    // The lease spans the transport publish timeout plus grace; fencing rejects stale completion.
    return this.store.claimRedrive(
      id,
      from,
      new Date(now - this.recovery.graceMs),
      randomBytes(16).toString('hex'),
      new Date(now + this.recovery.leaseMs),
      [
        ...(from !== 'redriving'
          ? [history(automatic ? 'auto_redrive' : 'redrive', actor)]
          : []),
        history(
          from !== 'redriving' ? 'redrive_attempt' : 'redrive_recovery_attempt',
          actor,
        ),
      ],
      automatic ? this.autoPolicy.delaysMs.length : undefined,
    );
  }
  async start() {
    await this.recover();
    this.recoveryTimer = setInterval(() => {
      void this.recover().catch(() => {
        /* Retry storage failures on the next pass. */
      });
    }, this.recovery.intervalMs);
    this.recoveryTimer.unref();
    await this.autoRedrive();
    this.autoTimer = setInterval(() => {
      void this.autoRedrive().catch(() => {
        /* Retry storage failures on the next scan. */
      });
    }, this.autoPolicy.scanIntervalMs);
    this.autoTimer.unref();
  }
  autoRedrive(): Promise<void> {
    if (this.stopping || !this.autoPolicy.enabled) return Promise.resolve();
    if (!this.autoPass)
      this.autoPass = this.scanAutomatic().finally(() => {
        this.autoPass = undefined;
      });
    return this.autoPass;
  }
  private async scanAutomatic() {
    for await (const candidate of this.store.autoCandidates(new Date())) {
      if (this.stopping) break;
      if (
        this.autoPolicy.exclude.includes(candidate.sourceQueue) ||
        this.autoPolicy.exclude.includes(candidate.dlq)
      )
        continue;
      if (candidate.autoRedriveCount >= this.autoPolicy.delaysMs.length) {
        if (
          await this.store.transition(
            candidate.id,
            'parked',
            'exhausted',
            history('auto_redrive_exhausted', AUTO_REDRIVE_ACTOR),
            { nextAutoRedriveAt: null },
          )
        )
          console.warn(
            JSON.stringify({
              event: 'DLQ automatic redrive exhausted',
              id: candidate.id,
              sourceQueue: candidate.sourceQueue,
              autoRedriveCount: candidate.autoRedriveCount,
            }),
          );
        continue;
      }
      if (!candidate.nextAutoRedriveAt) {
        const scheduled = scheduleAutoRedrive(
          candidate,
          undefined,
          this.autoPolicy,
        );
        if (
          !(await this.store.transition(
            candidate.id,
            'parked',
            scheduled.status,
            history('auto_redrive_scheduled', AUTO_REDRIVE_ACTOR),
            {
              nextAutoRedriveAt: scheduled.nextAutoRedriveAt,
              autoRedriveCount: scheduled.autoRedriveCount,
            },
          ))
        )
          continue;
        if (
          !scheduled.nextAutoRedriveAt ||
          scheduled.nextAutoRedriveAt > new Date()
        )
          continue;
      }
      const message = await this.claim(
        candidate.id,
        'parked',
        AUTO_REDRIVE_ACTOR,
        true,
      );
      if (!message) continue;
      try {
        await this.completeRedrive(message);
      } catch {
        /* Confirmed redrive recovery owns retries after a failed attempt. */
      }
    }
  }
  async mutate(
    action: 'redrive' | 'discard',
    values: unknown,
    actor: Actor,
    note?: unknown,
  ) {
    const selected = ids(values);
    if (note !== undefined && (typeof note !== 'string' || note.length > 2000))
      invalid('note must be at most 2000 characters');
    const results = [];
    for (const id of selected) {
      try {
        if (action === 'redrive') await this.redrive(id, actor);
        else {
          const current = await this.get(id);
          requireParked(current.status);
          if (
            !(await this.store.transition(
              id,
              current.status,
              'discarded',
              history('discard', actor, note as string | undefined),
              { resolvedAt: new Date(), nextAutoRedriveAt: null },
            ))
          )
            throw new DlqError(409, 'INVALID_STATUS', 'Message status changed');
        }
        results.push({
          id,
          status: action === 'redrive' ? 'redriven' : 'discarded',
        });
      } catch (error) {
        if (error instanceof DlqError)
          results.push({
            id,
            status: 'failed',
            error: {
              statusCode: error.statusCode,
              code: error.code,
              message: error.message,
            },
          });
        else
          results.push({
            id,
            status: 'failed',
            error: {
              statusCode: 503,
              code: 'DEPENDENCY_UNAVAILABLE',
              message: 'Redrive remains pending recovery',
            },
          });
      }
    }
    return { results };
  }
  async createJob(input: unknown, actor: Actor) {
    const filter: Filter = filterInput(input);
    const selected = await this.store.matching(filter, this.maxJob + 1);
    if (selected.length > this.maxJob)
      invalid(`Job exceeds ${this.maxJob} messages`);
    const job: StoredJob = {
      jobId: randomBytes(32).toString('hex'),
      status: 'queued',
      matched: selected.length,
      done: 0,
      failed: 0,
      ids: selected,
      processed: [],
      actor,
      createdAt: new Date(),
    };
    await this.store.createJob(job);
    this.schedule(job);
    return { jobId: job.jobId, matched: job.matched };
  }
  async getJob(id: string): Promise<Job> {
    const job = await this.store.getJob(identifier(id));
    if (!job) throw new DlqError(404, 'NOT_FOUND', 'Job not found');
    const { jobId, status, matched, done, failed, startedAt, finishedAt } = job;
    return { jobId, status, matched, done, failed, startedAt, finishedAt };
  }
  recover(): Promise<void> {
    if (this.stopping) return Promise.resolve();
    if (!this.recoveryPass)
      this.recoveryPass = this.recoverPass().finally(() => {
        this.recoveryPass = undefined;
      });
    return this.recoveryPass;
  }
  private async recoverPass() {
    for await (const candidate of this.store.recovering()) {
      if (this.stopping) break;
      const recoveryActor =
        candidate.history.at(-1)?.actorId === AUTO_REDRIVE_ACTOR.userId
          ? AUTO_REDRIVE_ACTOR
          : undefined;
      const message = await this.claim(
        candidate.id,
        'redriving',
        recoveryActor,
      );
      if (!message) continue;
      try {
        await this.completeRedrive(message);
      } catch {
        /* Other documents must still recover after a failed publish. */
      }
    }
    for (const job of await this.store.pendingJobs()) this.schedule(job);
  }
  private schedule(job: StoredJob) {
    if (this.jobs.has(job.jobId) || this.stopping) return;
    const work = this.runJob(job)
      .catch(() => {
        /* Persisted jobs resume after restart. */
      })
      .finally(() => this.jobs.delete(job.jobId));
    this.jobs.set(job.jobId, work);
  }
  private async runJob(job: StoredJob) {
    const owner = randomBytes(16).toString('hex');
    if (!(await this.store.startJob(job.jobId, owner, this.jobLeaseMs))) return;
    let ownsLease = true;
    let renewing: Promise<void> | undefined;
    const timer = setInterval(
      () => {
        if (renewing) return;
        renewing = this.store
          .renewJob(job.jobId, owner, this.jobLeaseMs)
          .then((owned) => {
            ownsLease = owned;
          })
          .catch(() => {
            ownsLease = false;
          })
          .finally(() => {
            renewing = undefined;
          });
      },
      Math.max(1, Math.floor(this.jobLeaseMs / 3)),
    );
    timer.unref();
    try {
      const fresh = await this.store.getJob(job.jobId);
      if (!fresh) return;
      const pending = fresh.ids.filter((id) => !fresh.processed.includes(id));
      while (pending.length && !this.stopping && ownsLease) {
        let deferred = false;
        for (const id of pending.splice(0, this.batchSize)) {
          if (this.stopping || !ownsLease) break;
          const outcome = await this.jobItem(id, fresh.actor);
          if (outcome === undefined) {
            pending.push(id);
            deferred = true;
            continue;
          }
          if (!(await this.store.progress(job.jobId, id, outcome, owner))) {
            ownsLease = false;
            break;
          }
        }
        if (deferred) await new Promise((resolve) => setTimeout(resolve, 100));
        else await new Promise<void>((resolve) => setImmediate(resolve));
      }
      if (!this.stopping && ownsLease)
        await this.store.finishJob(job.jobId, owner);
    } finally {
      clearInterval(timer);
      await renewing;
      await this.store.releaseJob(job.jobId, owner);
    }
  }
  private async jobItem(
    id: string,
    actor: Actor,
  ): Promise<boolean | undefined> {
    try {
      const message = await this.get(id);
      if (message.status === 'redriven') return false;
      if (message.status === 'discarded') return true;
      if (message.status === 'redriving') {
        const claimed = await this.claim(id);
        if (!claimed) return undefined;
        await this.completeRedrive(claimed);
      } else await this.redrive(id, actor);
      return false;
    } catch (error) {
      if (error instanceof DlqError && error.statusCode === 404) return true;
      // Active claims and uncertain publications are pending, never terminal job failures.
      return undefined;
    }
  }
  async stop() {
    this.stopping = true;
    clearInterval(this.recoveryTimer);
    clearInterval(this.autoTimer);
    await this.autoPass;
    await this.recoveryPass;
    await Promise.all(this.jobs.values());
  }
}
