import './lib/datadog.tracer.js';

import dotenv from 'dotenv';
dotenv.config();
import { Worker, Job } from 'bullmq';
import axios from 'axios';
import { processAudioToHls } from './processor.js';
import { verifyS3Connection } from './lib/s3.client.js';
import { redisConfig, verifyRedisConnection } from './lib/redis.config.js';
import {
  webhookQueue,
  type WebhookPayload,
  WebhookStatus,
} from './lib/webhook.queue.js';

interface TranscodePayload {
  trackId: string;
  rawAudioUrl: string;
  outboxId: string;
}

const WEBHOOK_URL =
  process.env.WEBHOOK_URL ||
  'http://localhost:5000/api/v1/track/webhook/transcode';
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET;

// Declare worker references globally so they can be monitored or shut down cleanly later
let transcodeWorker: Worker<TranscodePayload>;
let webhookWorker: Worker<WebhookPayload>;

console.log('🎧 System boot sequence initiated...');

(async () => {
  try {
    // 1. Fail Fast: Run the network verification check first
    await verifyS3Connection();
    await verifyRedisConnection();

    console.log('🎧 S3 Verified. Initializing queue workers...');

    /**
     * 2. HEAVY AUDIO TRANSCODING WORKER
     */
    transcodeWorker = new Worker<TranscodePayload>(
      'transcode-queue',
      async (job: Job<TranscodePayload>) => {
        const { trackId, rawAudioUrl, outboxId } = job.data;
        let completedAudioUrl: string | null = null;
        let transcodeError: Error | null = null;

        // Step 1: Isolate the heavy audio transcoding process
        try {
          completedAudioUrl = await processAudioToHls(trackId, rawAudioUrl);
          console.log(
            `[Transcode Worker][Job ${job.id}] Transcoding finished successfully for track: ${trackId}.`,
          );
        } catch (error: any) {
          transcodeError = error;
          console.error(
            `[Transcode Worker][Job ${job.id}] Transcoding engine failure occurred:`,
            error.message,
          );
        }

        // Step 2: Handle Success Pipeline
        if (completedAudioUrl) {
          const successPayload: WebhookPayload = {
            trackId,
            outboxId,
            status: WebhookStatus.SUCCESS,
            audioUrl: completedAudioUrl,
          };

          // If this throws, the error bubbles up to BullMQ.
          // The job will fail, allowing it to be retried so the webhook isn't lost!
          await webhookQueue.add('send-success-webhook', successPayload, {
            attempts: 5,
            backoff: { type: 'exponential', delay: 5000 },
          });

          console.log(
            `[Transcode Worker][Job ${job.id}] Dispatched success data to Webhook Queue.`,
          );
          return { success: true, audioUrl: completedAudioUrl };
        }

        // Step 3: Handle Failure Pipeline
        else {
          const failurePayload: WebhookPayload = {
            trackId,
            outboxId,
            status: WebhookStatus.FAILED,
            error: transcodeError?.message || 'Unknown transcoding error',
          };

          // Defensive catch: We want to attempt to notify our main app that it failed,
          // but if the Redis queue addition itself fails, we don't want to swallow the original transcode error.
          try {
            await webhookQueue.add('send-failure-webhook', failurePayload, {
              attempts: 3,
              backoff: 2000,
            });
            console.log(
              `[Transcode Worker][Job ${job.id}] Dispatched failure data to Webhook Queue.`,
            );
          } catch (queueError: any) {
            console.error(
              `[Transcode Worker][Job ${job.id}] CRITICAL: Failed to enqueue failure webhook:`,
              queueError.message,
            );
          }

          // Always throw the original transcode error so BullMQ marks the parent job as failed correctly
          throw (
            transcodeError ||
            new Error('Transcoding pipeline failed without an error message.')
          );
        }
      },
      { connection: redisConfig, concurrency: 2 },
    );

    /**
     * 3. LIGHTWEIGHT WEBHOOK DELIVERY WORKER
     */
    webhookWorker = new Worker<WebhookPayload>(
      'webhook-queue',
      async (job: Job<WebhookPayload>) => {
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

    // Attach Passive Monitoring Event Listeners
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

    console.log('🚀 Both workers are now listening and active!');
  } catch (startupError: any) {
    console.error(
      '🛑 SERVICE TERMINATION: Engine failed to boot due to configuration errors:',
      startupError.message,
    );
    process.exit(1);
  }
})();

/**
 * GRACEFUL SHUTDOWN HANDLER
 * Prevents active FFmpeg runs from being abruptly cut off during deployments.
 */
const handleShutdown = async (signal: string) => {
  console.log(
    `\n🛑 Received ${signal}. Initiating graceful shutdown sequence...`,
  );

  // .close() tells BullMQ to stop taking new jobs immediately,
  // but it returns a promise that resolves only when active jobs finish.
  const closePromises: Promise<void>[] = [];

  if (transcodeWorker) {
    console.log('⏳ Pausing Transcode Worker...');
    closePromises.push(transcodeWorker.close());
  }
  if (webhookWorker) {
    console.log('⏳ Pausing Webhook Worker...');
    closePromises.push(webhookWorker.close());
  }

  await Promise.all(closePromises);

  console.log('💤 All active jobs finished cleanly. Exiting safely.');
  process.exit(0);
};

// Listen for standard orchestration termination signals
process.on('SIGTERM', () => handleShutdown('SIGTERM')); // Sent by Docker/Kubernetes on restart
process.on('SIGINT', () => handleShutdown('SIGINT')); // Sent by Ctrl+C in terminal
