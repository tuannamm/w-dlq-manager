import { createHash } from 'node:crypto';

export type Status =
  'parked' | 'redriving' | 'redriven' | 'discarded' | 'exhausted';
export interface Actor {
  userId: string;
  name?: string;
}
export interface History {
  action: string;
  actorId?: string;
  actorName?: string;
  at: Date;
  note?: string;
}
export interface ParkedMessage {
  id: string;
  dlq: string;
  sourceQueue: string;
  originalExchange: string;
  originalRoutingKeys: string[];
  messageId?: string;
  type?: string;
  headers: Record<string, any>;
  properties: Record<string, any>;
  payloadRaw?: string;
  payloadRef?: string;
  payloadState?: 'uploading' | 'stored';
  payloadSize?: number;
  payloadPreview?: string;
  metadataRaw?: string;
  metadataRef?: string;
  metadataState?: 'uploading' | 'stored';
  parkingError?: string;
  payload?: unknown;
  deathCount: number;
  deathReason?: string;
  lastError?: string;
  firstDeathAt?: Date;
  parkedAt: Date;
  status: Status;
  redriveCount: number;
  autoRedriveCount: number;
  nextAutoRedriveAt: Date | null;
  resolvedAt?: Date;
  lastRedriveAttemptAt?: Date;
  redriveClaim?: string;
  redriveLeaseUntil?: Date;
  previousId?: string;
  history: History[];
}
export class DlqError extends Error {
  constructor(
    readonly statusCode: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}
export function requireParked(status: Status) {
  if (status !== 'parked' && status !== 'exhausted')
    throw new DlqError(
      409,
      'INVALID_STATUS',
      'Message must be parked or exhausted',
    );
}
export function history(action: string, actor?: Actor, note?: string): History {
  return {
    action,
    actorId: actor?.userId,
    actorName: actor?.name,
    at: new Date(),
    ...(note === undefined ? {} : { note }),
  };
}
export function parkingKey(
  dlq: string,
  identity: string,
  deathCount: number,
): string {
  return createHash('sha256')
    .update(JSON.stringify([dlq, identity, deathCount]))
    .digest('hex');
}
