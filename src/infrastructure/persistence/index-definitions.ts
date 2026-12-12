// Declarative inventory only; production indexes are owned by index_configs.
export const indexDefinitions = [
  {
    collection: 'dlq_messages',
    name: 'dlq_list_all',
    keys: {
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq',
    keys: {
      dlq: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_sourceQueue',
    keys: {
      sourceQueue: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_sourceQueue',
    keys: {
      dlq: 1,
      sourceQueue: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_type',
    keys: {
      type: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_type',
    keys: {
      dlq: 1,
      type: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_sourceQueue_type',
    keys: {
      sourceQueue: 1,
      type: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_sourceQueue_type',
    keys: {
      dlq: 1,
      sourceQueue: 1,
      type: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_status',
    keys: {
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_status',
    keys: {
      dlq: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_sourceQueue_status',
    keys: {
      sourceQueue: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_sourceQueue_status',
    keys: {
      dlq: 1,
      sourceQueue: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_type_status',
    keys: {
      type: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_type_status',
    keys: {
      dlq: 1,
      type: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_sourceQueue_type_status',
    keys: {
      sourceQueue: 1,
      type: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_list_dlq_sourceQueue_type_status',
    keys: {
      dlq: 1,
      sourceQueue: 1,
      type: 1,
      status: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_message_unique',
    keys: {
      dlq: 1,
      messageId: 1,
      deathCount: 1,
    },
    options: {
      unique: true,
      partialFilterExpression: {
        messageId: {
          $type: 'string',
        },
      },
    },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_summary_active',
    keys: {
      status: 1,
      dlq: 1,
      sourceQueue: 1,
      parkedAt: 1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_redriving',
    keys: {
      status: 1,
    },
    options: {
      partialFilterExpression: {
        status: 'redriving',
      },
    },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_resolved_ttl',
    keys: {
      resolvedAt: 1,
    },
    options: {
      expireAfterSeconds: 2592000,
    },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_auto_redrive_due',
    keys: {
      status: 1,
      nextAutoRedriveAt: 1,
    },
    options: {
      partialFilterExpression: {
        status: 'parked',
      },
    },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_message_chain',
    keys: {
      messageId: 1,
      sourceQueue: 1,
      parkedAt: -1,
      _id: -1,
    },
    options: {},
  },
  {
    collection: 'dlq_jobs',
    name: 'dlq_jobs_status_created',
    keys: {
      status: 1,
      createdAt: 1,
    },
    options: {},
  },
  {
    collection: 'dlq_payloads.chunks',
    name: 'dlq_payload_chunks',
    keys: {
      files_id: 1,
      n: 1,
    },
    options: {
      unique: true,
    },
  },
  {
    collection: 'dlq_payloads.files',
    name: 'dlq_payload_cleanup',
    keys: {
      uploadDate: 1,
    },
    options: {},
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_payload_reference',
    keys: { payloadRef: 1 },
    options: { partialFilterExpression: { payloadRef: { $exists: true } } },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_metadata_reference',
    keys: { metadataRef: 1 },
    options: { partialFilterExpression: { metadataRef: { $exists: true } } },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_pending_upload_id',
    keys: { 'pendingUploads.id': 1 },
    options: {
      partialFilterExpression: { 'pendingUploads.id': { $exists: true } },
    },
  },
  {
    collection: 'dlq_messages',
    name: 'dlq_pending_upload_started',
    keys: { 'pendingUploads.startedAt': 1 },
    options: {
      partialFilterExpression: {
        'pendingUploads.startedAt': { $exists: true },
      },
    },
  },
] as const;
