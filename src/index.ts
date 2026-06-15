// audio-procession-container/index.ts
import dotenv from 'dotenv';
dotenv.config();
import { Worker, Job } from 'bullmq';
import axios from 'axios';
import { processAudioToHls } from './processor';
import { redisConfig } from './lib/redis.config';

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

const worker = new Worker<TranscodePayload>(
  'transcode-queue',
  async (job: Job<TranscodePayload>) => {
    const { trackId, rawAudioUrl, outboxId } = job.data;

    try {
      // 1. Transcode the file
      const completedAudioUrl = await processAudioToHls(trackId, rawAudioUrl);

      // 2. Send success webhook
      await axios.post(
        WEBHOOK_URL,
        {
          trackId,
          outboxId,
          status: 'success',
          audioUrl: completedAudioUrl,
        },
        {
          headers: {
            'Content-Type': 'application/json',
            'x-webhook-secret': WEBHOOK_SECRET,
          },
        },
      );
      console.log(
        `[Job ${job.id}] Dispatched transcode success webhook for track: ${trackId}`,
      );
    } catch (error: any) {
      console.error(
        `[Job ${job.id}] Process processing exception occurred:`,
        error.message,
      );

      // 🛑 DEFENSIVE CHECK: If the error came from the WEBHOOK itself failing,
      // do NOT try to send another failure webhook. The server is down or the IDs don't exist.
      if (axios.isAxiosError(error) && error.config?.url === WEBHOOK_URL) {
        console.error(
          `[Job ${job.id}] Webhook target rejected the call with status ${error.response?.status}. Aborting to prevent recursive loops.`,
        );
        throw error;
      }

      // 3. Send failure webhook ONLY if the transcoding engine itself broke
      await axios
        .post(
          WEBHOOK_URL,
          {
            trackId,
            outboxId,
            status: 'failed',
            error: error.message,
          },
          {
            headers: {
              'Content-Type': 'application/json',
              'x-webhook-secret': WEBHOOK_SECRET,
            },
          },
        )
        .catch((err) =>
          console.error(
            'CRITICAL: Could not dispatch failure webhook:',
            err.message,
          ),
        );

      throw error;
    }
  },
  { connection: redisConfig, concurrency: 2 },
);

worker.on('failed', (job, err) => {
  console.error(
    `[Job ${job?.id}] Marked as FAILED inside BullMQ queue:`,
    err.message,
  );
});
