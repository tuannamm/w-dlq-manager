import type { Actor, ParkedMessage, History } from '../domain/message';

export interface Filter {
  dlq?: string;
  sourceQueue?: string;
  type?: string;
  status?: string;
  from?: string;
  to?: string;
}
export interface ListInput extends Filter {
  limit?: number;
  cursor?: string;
}
export interface Job {
  jobId: string;
  status: 'queued' | 'running' | 'completed';
  matched: number;
  done: number;
  failed: number;
  startedAt?: Date;
  finishedAt?: Date;
}
export interface StoredJob extends Job {
  ids: string[];
  processed: string[];
  actor: Actor;
  createdAt: Date;
}
export abstract class DlqStore {
  abstract parkFailure(message: ParkedMessage, error: unknown): Promise<void>;
  abstract loadPayload(message: ParkedMessage): Promise<Buffer>;
  abstract cleanupPayloads(): Promise<void>;
  abstract park(message: ParkedMessage): Promise<void>;
  abstract get(id: string): Promise<ParkedMessage | null>;
  abstract previous(message: ParkedMessage): Promise<ParkedMessage | undefined>;
  abstract transition(
    id: string,
    from: string,
    to: string,
    entry: History,
    extra?: Record<string, unknown>,
  ): Promise<ParkedMessage | null>;
  abstract list(
    input: ListInput,
  ): Promise<{ items: Partial<ParkedMessage>[]; nextCursor: string | null }>;
  abstract summary(): Promise<unknown[]>;
  abstract claimRedrive(
    id: string,
    from: string,
    before: Date,
    token: string,
    leaseUntil: Date,
    entries: History[],
    automaticLimit?: number,
  ): Promise<ParkedMessage | null>;
  abstract settleRedrive(
    id: string,
    token: string,
    succeeded: boolean,
  ): Promise<void>;
  abstract autoCandidates(now: Date): AsyncIterable<ParkedMessage>;
  abstract recovering(): AsyncIterable<ParkedMessage>;
  abstract matching(filter: Filter, max: number): Promise<string[]>;
  abstract createJob(job: StoredJob): Promise<void>;
  abstract getJob(id: string): Promise<StoredJob | null>;
  abstract pendingJobs(): Promise<StoredJob[]>;
  abstract startJob(
    id: string,
    owner: string,
    leaseMs: number,
  ): Promise<boolean>;
  abstract renewJob(
    id: string,
    owner: string,
    leaseMs: number,
  ): Promise<boolean>;
  abstract releaseJob(id: string, owner: string): Promise<void>;
  abstract progress(
    id: string,
    messageId: string,
    failed: boolean,
    owner: string,
  ): Promise<boolean>;
  abstract finishJob(id: string, owner: string): Promise<void>;
}
export abstract class RedrivePublisher {
  abstract publish(message: ParkedMessage): Promise<void>;
}
