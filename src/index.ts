import dotenv from 'dotenv';
dotenv.config();
import { Worker, Job } from 'bullmq';
import axios from 'axios';
import { processAudioToHls } from './processor';
import { redisConfig } from './lib/redis.config';
import {
  webhookQueue,
  type WebhookPayload,
  WebhookStatus,
} from './lib/webhook.queue';

interface TranscodePayload {
  trackId: string;
  rawAudioUrl: string;
  outboxId: string;
}

const WEBHOOK_URL =
  process.env.WEBHOOK_URL ||
  'http://localhost:5000/api/track/webhook/transcode';
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;

console.log('🎧 FFmpeg Worker started...');

/**
 * 1. HEAVY AUDIO TRANSCODING WORKER
 * Its ONLY job is processing and uploading to S3. Network issues do not rollback compute.
 */
const transcodeWorker = new Worker<TranscodePayload>(
  'transcode-queue',
  async (job: Job<TranscodePayload>) => {
    const { trackId, rawAudioUrl, outboxId } = job.data;

    try {
      // Execute compute & S3 uploads
      const completedAudioUrl = await processAudioToHls(trackId, rawAudioUrl);
      console.log(
        `[Transcode Worker][Job ${job.id}] Transcoding finished successfully for track: ${trackId}.`,
      );

      // Enforce payload compliance explicitly using the interface and enum
      const successPayload: WebhookPayload = {
        trackId,
        outboxId,
        status: WebhookStatus.SUCCESS,
        audioUrl: completedAudioUrl,
      };

      // Offload the success message to the lightweight queue
      await webhookQueue.add('send-success-webhook', successPayload, {
        attempts: 5,
        backoff: {
          type: 'exponential',
          delay: 5000,
        },
      });
      console.log(
        `[Transcode Worker][Job ${job.id}] Dispatched success data to Webhook Queue.`,
      );

      return { success: true };
    } catch (error: any) {
      console.error(
        `[Transcode Worker][Job ${job.id}] Transcoding engine failure occurred:`,
        error.message,
      );

      // Enforce payload compliance explicitly for the failure path
      const failurePayload: WebhookPayload = {
        trackId,
        outboxId,
        status: WebhookStatus.FAILED,
        error: error.message,
      };

      // Forward the processing engine failure status to the main app via the webhook queue
      await webhookQueue.add('send-failure-webhook', failurePayload, {
        attempts: 3,
        backoff: 2000,
      });

      throw error;
    }
  },
  { connection: redisConfig, concurrency: 2 },
);

/**
 * 2. LIGHTWEIGHT WEBHOOK DELIVERY WORKER
 * Runs in parallel inside the same process. Pure I/O bound.
 */
const webhookWorker = new Worker<WebhookPayload>(
  'webhook-queue',
  async (job: Job<WebhookPayload>) => {
    // job.data is now safely inferred as WebhookPayload by BullMQ
    console.log(
      `[Webhook Worker][Job ${job.id}] Attemping webhook delivery for track ${job.data.trackId} (Status: ${job.data.status})... Attempt #${job.attemptsMade + 1}`,
    );

    try {
      await axios.post(WEBHOOK_URL, job.data, {
        headers: {
          'Content-Type': 'application/json',
          'x-webhook-secret': WEBHOOK_SECRET,
        },
      });
      console.log(
        `[Webhook Worker][Job ${job.id}] Webhook successfully accepted by Main Application.`,
      );
    } catch (error: any) {
      console.error(
        `[Webhook Worker][Job ${job.id}] Webhook network delivery failed:`,
        error.message,
      );
      throw error;
    }
  },
  { connection: redisConfig, concurrency: 5 },
);

// Passive Monitoring Logs
transcodeWorker.on('failed', (job, err) => {
  console.error(
    `[Transcode Queue] Job ${job?.id} failed out entirely:`,
    err.message,
  );
});

webhookWorker.on('failed', (job, err) => {
  console.error(
    `[Webhook Queue] Job ${job?.id} exhausted all backoff retries without reaching main app:`,
    err.message,
  );
});
