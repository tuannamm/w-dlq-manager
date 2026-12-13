import {
  Injectable,
  Module,
  type DynamicModule,
  type OnApplicationBootstrap,
  type OnModuleDestroy,
} from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { HealthModule } from '@lib-infrastructure/core';
import {
  DatabaseModule,
  createDatabaseIndicator,
  getDatabaseConnectionToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
import { ServiceDiscoveryModule } from '@org/service-discovery-client';
import { resolveConfig, type DlqConfig } from './bootstrap/config';
import { DlqMetrics } from './metrics';
import { DlqManager } from './application/dlq-manager';
import { DlqStore } from './application/ports';
import { MongoDlqStore } from './infrastructure/persistence/mongo-dlq.store';
import { DlqTransport } from './infrastructure/rabbitmq/dlq-transport';
import {
  configureRpcPrefix,
  DlqController,
} from './presentation/dlq.controller';

@Injectable()
class DlqLifecycle implements OnApplicationBootstrap, OnModuleDestroy {
  constructor(
    private manager: DlqManager,
    private transport: DlqTransport,
  ) {}
  async onApplicationBootstrap() {
    await this.manager.start();
    await this.transport.start();
  }
  async onModuleDestroy() {
    await this.manager.stop();
    await this.transport.stop();
  }
}
@Module({})
export class AppModule {
  static async forRoot(): Promise<DynamicModule> {
    const env = await ConfigModule.forRoot({ isGlobal: true, cache: true });
    const config: DlqConfig = resolveConfig();
    configureRpcPrefix(config.prefix);
    const database = DatabaseModule.forRoot({ autoIndex: false });
    let activeTransport: DlqTransport | undefined;
    return {
      module: AppModule,
      imports: [
        env,
        database,
        GatewayRpcModule.forRoot(),
        ServiceDiscoveryModule.forRoot({
          service: process.env.SERVICE_NAME || 'w-dlq-manager',
          port: config.port,
        }),
        HealthModule.forRootAsync({
          imports: [database],
          inject: [getDatabaseConnectionToken()],
          useFactory: (connection: DatabaseConnection) => ({
            indicators: [
              createDatabaseIndicator(connection),
              {
                name: 'rabbitmq',
                probes: ['ready'],
                check: async () => ({
                  status: activeTransport?.ready ? 'up' : 'down',
                }),
              },
            ],
          }),
        }),
      ],
      controllers: [DlqController],
      providers: [
        {
          provide: DlqStore,
          inject: [getDatabaseConnectionToken()],
          useFactory: (connection: DatabaseConnection) =>
            new MongoDlqStore(
              connection.getClient().db(connection.name),
              config.messagesCollection,
              config.jobsCollection,
              {
                inlineMaxBytes: config.inlinePayloadMaxBytes,
                bucket: config.payloadBucket,
                cleanupIntervalMs: config.payloadCleanupIntervalMs,
                orphanGraceMs: config.payloadOrphanGraceMs,
                sweepIntervalMs: config.payloadSweepIntervalMs,
              },
            ),
        },
        {
          provide: DlqTransport,
          inject: [DlqStore],
          useFactory: (store: DlqStore) =>
            (activeTransport = new DlqTransport(store, config)),
        },
        {
          provide: DlqManager,
          inject: [DlqStore, DlqTransport],
          useFactory: (store: DlqStore, transport: DlqTransport) =>
            new DlqManager(
              store,
              transport,
              config.maxJob,
              config.batchSize,
              {
                intervalMs: config.recoveryIntervalMs,
                graceMs: config.recoveryGraceMs,
                leaseMs: config.timeoutMs + config.recoveryGraceMs + 1000,
              },
              config.autoRedrive,
              config.jobLeaseMs,
            ),
        },
        DlqLifecycle,
        {
          provide: DlqMetrics,
          inject: [DlqStore],
          useFactory: (store: MongoDlqStore) => new DlqMetrics(store),
        },
      ],
      exports: [DlqStore, DlqTransport, DlqManager],
    };
  }
}
