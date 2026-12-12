import {
  Catch,
  Controller,
  UseFilters,
  type ArgumentsHost,
  type ExceptionFilter,
} from '@nestjs/common';
import { MessagePattern, Payload } from '@nestjs/microservices';
import { CurrentActor } from '@lib-infrastructure/gateway-rpc/worker';
import { GatewayInputError } from '@lib-infrastructure/gateway-rpc';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';
import { throwError } from 'rxjs';
import { DlqManager } from '../application/dlq-manager';
import { DlqError } from '../domain/message';
import {
  IdInput,
  JobIdInput,
  JobInput,
  ListInput,
  MutationInput,
} from './dlq.inputs';

export function rpcError(error: unknown) {
  if (error instanceof DlqError)
    return {
      statusCode: error.statusCode,
      code: error.code,
      message: error.message,
    };
  if (error instanceof GatewayInputError) {
    const payload = error.toPayload();
    return {
      ...payload,
      statusCode: payload.statusCode === 400 ? 422 : payload.statusCode,
    };
  }
  return {
    statusCode: 503,
    code: 'DEPENDENCY_UNAVAILABLE',
    message: 'DLQ dependency unavailable',
  };
}
@Catch()
export class DlqErrorFilter implements ExceptionFilter {
  catch(error: unknown, _host: ArgumentsHost) {
    return throwError(() => rpcError(error));
  }
}
@Controller()
@UseFilters(DlqErrorFilter)
export class DlqController {
  constructor(private readonly manager: DlqManager) {}
  @MessagePattern('dlq.summary') summary(@CurrentActor() _actor: GatewayActor) {
    return this.manager.summary();
  }
  @MessagePattern('dlq.messages.list') list(
    @Payload() input: ListInput,
    @CurrentActor() _actor: GatewayActor,
  ) {
    return this.manager.list(input);
  }
  @MessagePattern('dlq.messages.get') get(
    @Payload() input: IdInput,
    @CurrentActor() _actor: GatewayActor,
  ) {
    return this.manager.get(input.id);
  }
  @MessagePattern('dlq.messages.redrive') redrive(
    @Payload() input: MutationInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.manager.mutate('redrive', input.ids, actor);
  }
  @MessagePattern('dlq.messages.discard') discard(
    @Payload() input: MutationInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.manager.mutate('discard', input.ids, actor, input.note);
  }
  @MessagePattern('dlq.jobs.redrive') job(
    @Payload() input: JobInput,
    @CurrentActor() actor: GatewayActor,
  ) {
    return this.manager.createJob(input.filter, actor);
  }
  @MessagePattern('dlq.jobs.get') getJob(
    @Payload() input: JobIdInput,
    @CurrentActor() _actor: GatewayActor,
  ) {
    return this.manager.getJob(input.jobId);
  }
}

export function configureRpcPrefix(prefix: string) {
  // Set before Nest scans controllers, including service-discovery pattern collection.
  for (const method of [
    'summary',
    'list',
    'get',
    'redrive',
    'discard',
    'job',
    'getJob',
  ] as const) {
    const suffix = {
      summary: 'summary',
      list: 'messages.list',
      get: 'messages.get',
      redrive: 'messages.redrive',
      discard: 'messages.discard',
      job: 'jobs.redrive',
      getJob: 'jobs.get',
    }[method];
    MessagePattern(`${prefix}.${suffix}`)(
      DlqController.prototype,
      method,
      Object.getOwnPropertyDescriptor(DlqController.prototype, method)!,
    );
  }
}
