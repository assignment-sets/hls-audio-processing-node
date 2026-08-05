import dotenv from 'dotenv';
dotenv.config();

import { webhookQueue } from './lib/webhook.queue.js';

async function previewAndRetryFailedWebhooks() {
  try {
    console.log('🔍 Fetching failed webhook jobs from Redis...');

    // 1. Fetch up to 100 failed jobs
    const failedJobs = await webhookQueue.getFailed(0, 100);

    if (failedJobs.length === 0) {
      console.log('✨ No failed webhook jobs found in the queue.');
      return;
    }

    console.log(`⚠️ Found ${failedJobs.length} failed job(s):\n`);

    // 2. Log details for each failed job
    for (const job of failedJobs) {
      console.log(`----------------------------------------`);
      console.log(`Job ID:         ${job.id}`);
      console.log(`Track ID:       ${job.data.trackId}`);
      console.log(`Outbox ID:      ${job.data.outboxId}`);
      console.log(`Status:         ${job.data.status}`);
      console.log(`Failed Reason:  ${job.failedReason}`);
      console.log(`Payload:`, JSON.stringify(job.data, null, 2));

      //   await job.retry();
      //   console.log(`🔄 Retried job ${job.id}`);
    }
  } catch (error: any) {
    console.error('❌ Error reading failed jobs:', error.message);
  } finally {
    // 3. Gracefully close the queue Redis connection so the CLI exits cleanly
    await webhookQueue.close();
    console.log('\n👋 Script finished. Connection closed.');
  }
}

previewAndRetryFailedWebhooks();
