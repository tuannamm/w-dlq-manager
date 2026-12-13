import { onShutdown, shutdownTelemetry } from '@lib-infrastructure/observability/register';
import { JsonLogger } from '@lib-infrastructure/observability';
import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { AppModule } from './app.module';
import { resolveConfig } from './bootstrap/config';

async function bootstrap() {
  const app = await NestFactory.create(await AppModule.forRoot(), {
    abortOnError: false, logger: new JsonLogger(),
  });
  onShutdown(async () => {
    try { await app.close(); }
    finally { await shutdownTelemetry(); }
  });
  try {
    const config = resolveConfig();
    app.connectMicroservice<MicroserviceOptions>({
      transport: Transport.TCP,
      options: { host: config.host, port: config.port },
    });
    await app.init();
    await app.startAllMicroservices();
  } catch (error) {
    await app.close();
    throw error;
  }
}
void bootstrap().catch(async () => {
  new JsonLogger().error(
    'DLQ worker startup failed; check configuration and dependency availability',
  );
  await shutdownTelemetry();
  process.exitCode = 1;
});
