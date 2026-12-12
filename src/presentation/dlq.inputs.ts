import { Allow } from 'class-validator';

// Value validation lives in the application so direct callers share the RPC contract.
export class ListInput {
  @Allow() dlq?: string;
  @Allow() sourceQueue?: string;
  @Allow() type?: string;
  @Allow() status?: string;
  @Allow() from?: string;
  @Allow() to?: string;
  @Allow() limit?: number;
  @Allow() cursor?: string;
}
export class IdInput {
  @Allow() id: string;
}
export class MutationInput {
  @Allow() ids: string[];
  @Allow() note?: string;
}
export class JobInput {
  @Allow() filter: Record<string, unknown>;
}
export class JobIdInput {
  @Allow() jobId: string;
}
