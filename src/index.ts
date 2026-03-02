import dotenv from 'dotenv';
dotenv.config();

import { Worker, Job } from 'bullmq';
import { processAudioToHls } from './processor';
import { redisConfig } from './lib/redis.config';

interface TranscodePayload {
  trackId: string;
  rawAudioUrl: string;
}

console.log('🎧 FFmpeg Worker started, waiting for jobs...');

const worker = new Worker<TranscodePayload>(
  'transcode-queue',
  async (job: Job<TranscodePayload>) => {
    const { trackId, rawAudioUrl } = job.data;

    console.log(`[Job ${job.id}] Starting transcode for Track: ${trackId}`);

    try {
      // Execute the processing logic
      await processAudioToHls(trackId, rawAudioUrl);

      console.log(`[Job ${job.id}] Success: Transcode complete!`);
    } catch (error: any) {
      // Log the specific failure for debugging
      console.error(`[Job ${job.id}] Error during processing:`, error.message);

      // CRITICAL: Re-throwing so BullMQ knows the job failed
      throw error;
    }
  },
  {
    connection: redisConfig,
    concurrency: 2,
  },
);

worker.on('failed', (job, err) => {
  console.error(`[Job ${job?.id}] Failed:`, err.message);
});
