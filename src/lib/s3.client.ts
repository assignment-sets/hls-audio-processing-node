import { S3Client } from '@aws-sdk/client-s3';

// Evaluate dynamically when needed
export const getS3Client = () => {
  if (!process.env.AWS_REGION) {
    throw new Error(
      'CRITICAL: AWS_REGION is not defined in environment variables.',
    );
  }

  return new S3Client({
    region: process.env.AWS_REGION,
  });
};
