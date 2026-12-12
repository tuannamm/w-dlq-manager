import { Entity, Field } from '@lib-infrastructure/database';
import { Schema } from 'mongoose';
import type { ParkedMessage } from '../../domain/message';

@Entity({ collection: 'dlq_messages', autoIndex: false, autoCreate: false })
export class DlqMessageEntity {
  @Field({ type: String }) _id: string;
  @Field({ type: String }) dlq: string;
  @Field({ type: String }) sourceQueue: string;
  @Field({ type: String }) originalExchange: string;
  @Field({ type: [String] }) originalRoutingKeys: string[];
  @Field({ type: String }) messageId?: string;
  @Field({ type: String }) type?: string;
  @Field({ type: Schema.Types.Mixed }) headers: Record<string, unknown>;
  @Field({ type: Schema.Types.Mixed }) properties: Record<string, unknown>;
  @Field({ type: String }) payloadRaw?: string;
  @Field({ type: String }) payloadRef?: string;
  @Field({ type: String }) payloadState?: 'uploading' | 'stored';
  @Field({ type: Number }) payloadSize?: number;
  @Field({ type: String }) payloadPreview?: string;
  @Field({ type: String }) metadataRaw?: string;
  @Field({ type: String }) metadataRef?: string;
  @Field({ type: String }) metadataState?: 'uploading' | 'stored';
  @Field({ type: [Schema.Types.Mixed] })
  pendingUploads?: { id: string; startedAt: Date }[];
  @Field({ type: String }) parkingError?: string;
  @Field({ type: Schema.Types.Mixed }) payload?: unknown;
  @Field({ type: Number }) deathCount: number;
  @Field({ type: String }) deathReason?: string;
  @Field({ type: String }) lastError?: string;
  @Field({ type: Date }) firstDeathAt?: Date;
  @Field({ type: Date }) parkedAt: Date;
  @Field({ type: String }) status: string;
  @Field({ type: Number }) redriveCount: number;
  @Field({ type: Number }) autoRedriveCount: number;
  @Field({ type: Date }) nextAutoRedriveAt: Date | null;
  @Field({ type: Date }) resolvedAt?: Date;
  @Field({ type: Date }) lastRedriveAttemptAt?: Date;
  @Field({ type: String }) redriveClaim?: string;
  @Field({ type: Date }) redriveLeaseUntil?: Date;
  @Field({ type: String }) previousId?: string;
  @Field({ type: [Schema.Types.Mixed] }) history: unknown[];
}
@Entity({ collection: 'dlq_jobs', autoIndex: false, autoCreate: false })
export class DlqJobEntity {
  @Field({ type: String }) _id: string;
  @Field({ type: String }) status: string;
  @Field({ type: String }) leaseOwner?: string;
  @Field({ type: Date }) leaseUntil?: Date;
  @Field({ type: Number }) matched: number;
  @Field({ type: Number }) done: number;
  @Field({ type: Number }) failed: number;
  @Field({ type: Date }) createdAt: Date;
  @Field({ type: Date }) startedAt?: Date;
  @Field({ type: Date }) finishedAt?: Date;
  @Field({ type: [String] }) ids: string[];
  @Field({ type: [String] }) processed: string[];
  @Field({ type: Schema.Types.Mixed }) actor: unknown;
}
export class DlqMapper {
  static toDocument(message: ParkedMessage) {
    const { id, ...rest } = message;
    return { _id: id, ...rest };
  }
  static toDomain(document: Record<string, any>): ParkedMessage {
    // pendingUploads is storage bookkeeping and never leaves this layer.
    const { _id, pendingUploads: _pending, ...rest } = document;
    return {
      autoRedriveCount: 0,
      nextAutoRedriveAt: null,
      id: String(_id),
      ...rest,
    } as ParkedMessage;
  }
}
