import { Queue } from 'bullmq';
import { redisConfig } from './redis.config.js';

export enum WebhookStatus {
  SUCCESS = 'success',
  FAILED = 'failed',
}

export interface WebhookPayload {
  trackId: string;
  outboxId: string;
  status: WebhookStatus;
  audioUrl?: string;
  error?: string;
}

export const webhookQueue = new Queue<WebhookPayload>('webhook-queue', {
  connection: redisConfig,
});
