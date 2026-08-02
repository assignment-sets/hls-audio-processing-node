// src/lib/s3.client.ts
import { S3Client, ListObjectsV2Command } from '@aws-sdk/client-s3';

let s3Instance: S3Client | null = null;

/**
 * Retrieves the shared S3 Client instance.
 * Instantiates synchronously; configuration errors throw immediately.
 */
export const getS3Client = (): S3Client => {
  if (s3Instance) return s3Instance;

  const region = process.env.AWS_REGION;
  const bucket = process.env.S3_BUCKET_NAME;

  if (!region || !bucket) {
    throw new Error(
      `CRITICAL: Missing required S3 configuration env vars. Region: ${region}, Bucket: ${bucket}`,
    );
  }

  try {
    s3Instance = new S3Client({ region });
    return s3Instance;
  } catch (error: any) {
    throw new Error(
      `CRITICAL: Failed to initialize S3Client class structure: ${error.message}`,
    );
  }
};

/**
 * WARMUP: Validates network connectivity and AWS credentials immediately on boot.
 * Call this inside index.ts before spinning up the BullMQ workers.
 */
export const verifyS3Connection = async (): Promise<void> => {
  const s3 = getS3Client();
  const bucket = process.env.S3_BUCKET_NAME;

  try {
    // A lightweight network call to ensure credentials and bucket access are 100% operational
    await s3.send(new ListObjectsV2Command({ Bucket: bucket, MaxKeys: 1 }));
    console.log(
      '✅ S3 connection and bucket permissions verified successfully.',
    );
  } catch (error: any) {
    console.error(
      '❌ CRITICAL: S3 Authentication or Connection failed on startup!',
    );
    throw error; // Intentionally crash the application process immediately
  }
};
