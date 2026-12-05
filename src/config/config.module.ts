import { Global, Module } from '@nestjs/common';
import { AppConfigService } from './config.service';
import { JsonLoggerService } from '../common/logger/json-logger.service';

@Global()
@Module({
  providers: [
    {
      provide: AppConfigService,
      useFactory: () => new AppConfigService(process.env),
    },
    JsonLoggerService,
  ],
  exports: [AppConfigService, JsonLoggerService],
})
export class AppConfigModule {}
