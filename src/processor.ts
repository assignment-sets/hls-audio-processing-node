import { GetObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import ffmpeg from 'fluent-ffmpeg';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
import fs from 'fs';
import path from 'path';
import { pipeline } from 'stream/promises';
import crypto from 'crypto';
import { getS3Client } from './lib/s3.client';

ffmpeg.setFfmpegPath(ffmpegInstaller.path);

export const processAudioToHls = async (
  trackId: string,
  rawAudioKey: string,
): Promise<string> => {
  const s3 = getS3Client();
  const BUCKET = process.env.S3_BUCKET_NAME;

  if (!BUCKET) throw new Error('CRITICAL: S3_BUCKET_NAME is missing!');

  const tmpId = crypto.randomUUID();
  const inputPath = path.join('/tmp', `${tmpId}_input`);
  const outputDir = path.join('/tmp', `${tmpId}_output`);

  try {
    // 1. Setup temp directories
    if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });

    // 2. Download raw audio from S3
    console.log(`Downloading ${rawAudioKey} from S3 bucket: ${BUCKET}...`);
    const { Body } = await s3.send(
      new GetObjectCommand({ Bucket: BUCKET, Key: rawAudioKey }),
    );
    if (!Body) throw new Error('S3 object body is empty');
    await pipeline(
      Body as NodeJS.ReadableStream,
      fs.createWriteStream(inputPath),
    );

    // 3. Transcode to HLS
    console.log(`Transcoding to HLS...`);
    const m3u8Filename = 'master.m3u8';

    await new Promise<void>((resolve, reject) => {
      ffmpeg(inputPath)
        .addOptions([
          '-map 0:a',
          '-c:a aac',
          '-b:a 128k',
          '-threads 2', // Hard cap CPU utilization per FFmpeg instance to avoid starvation
          '-f hls',
          '-hls_time 10',
          '-hls_list_size 0',
          '-hls_segment_filename',
          path.join(outputDir, 'chunk_%03d.ts'),
        ])
        .output(path.join(outputDir, m3u8Filename))
        .on('end', () => resolve())
        .on('error', (err) => reject(err))
        .run();
    });

    // 4. Upload HLS files back to S3 in Batches
    console.log(`Uploading HLS files to S3...`);
    const files = fs.readdirSync(outputDir);
    const s3OutputDir = `processed-tracks/${trackId}`;

    // Bulk uploads with a safety batch limit of 5 to maximize throughput without overloading network sockets
    const BATCH_SIZE = 5;

    for (let i = 0; i < files.length; i += BATCH_SIZE) {
      const batchFiles = files.slice(i, i + BATCH_SIZE);

      const uploadPromises = batchFiles.map((file) => {
        const filePath = path.join(outputDir, file);
        const isM3u8 = file.endsWith('.m3u8');

        return s3.send(
          new PutObjectCommand({
            Bucket: BUCKET,
            Key: `${s3OutputDir}/${file}`,
            Body: fs.createReadStream(filePath),
            ContentType: isM3u8
              ? 'application/vnd.apple.mpegurl'
              : 'video/MP2T',
          }),
        );
      });

      // Execute this small chunk of uploads simultaneously
      await Promise.all(uploadPromises);
    }

    // 5. Build and return the absolute master playlist URL
    const finalUrl = `https://${BUCKET}.s3.${process.env.AWS_REGION}.amazonaws.com/${s3OutputDir}/${m3u8Filename}`;
    return finalUrl;
  } catch (error: any) {
    console.error('Processing error:', error.message);
    throw error;
  } finally {
    // Clean up temp local workspace
    if (fs.existsSync(inputPath)) fs.unlinkSync(inputPath);
    if (fs.existsSync(outputDir))
      fs.rmSync(outputDir, { recursive: true, force: true });
  }
};
