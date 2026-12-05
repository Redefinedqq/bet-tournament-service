import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { JsonLoggerService } from './common/logger/json-logger.service';
import { AppConfigService } from './config/config.service';

async function bootstrap(): Promise<void> {
  const logger = new JsonLoggerService();
  const app = await NestFactory.create(AppModule, {
    logger,
    bufferLogs: true,
  });

  app.useLogger(logger);
  app.enableShutdownHooks();

  const config = app.get(AppConfigService);
  await app.listen(config.port);

  logger.logEvent(
    'info',
    `HTTP server listening on port ${config.port}`,
    { event: 'app.started', port: config.port },
    'Bootstrap',
  );
}

void bootstrap();
