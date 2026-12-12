import { NestFactory } from '@nestjs/core';
import { Transport, type MicroserviceOptions } from '@nestjs/microservices';
import { AppModule } from './app.module';
import { resolveConfig } from './bootstrap/config';

async function bootstrap() {
  const app = await NestFactory.create(await AppModule.forRoot(), {
    abortOnError: false,
  });
  app.enableShutdownHooks();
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
void bootstrap().catch(() => {
  console.error(
    'DLQ worker startup failed; check configuration and dependency availability',
  );
  process.exitCode = 1;
});
