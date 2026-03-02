import {
  S3Client,
  GetObjectCommand,
  PutObjectCommand,
} from '@aws-sdk/client-s3';
import ffmpeg from 'fluent-ffmpeg';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
import axios from 'axios';
import fs from 'fs';
import path from 'path';
import { pipeline } from 'stream/promises';
import crypto from 'crypto';
import { s3Client, BUCKET_NAME } from './lib/s3.client';

// Use the local binary so you don't have to install ffmpeg on your dev machine manually
ffmpeg.setFfmpegPath(ffmpegInstaller.path);

const s3 = s3Client;
const BUCKET = BUCKET_NAME!;
const WEBHOOK_URL = process.env.WEBHOOK_URL!;

export const processAudioToHls = async (
  trackId: string,
  rawAudioKey: string,
) => {
  const tmpId = crypto.randomUUID();
  const inputPath = path.join('/tmp', `${tmpId}_input`);
  const outputDir = path.join('/tmp', `${tmpId}_output`);

  try {
    // 1. Setup temp directories
    if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });

    // 2. Download raw audio from S3
    console.log(`Downloading ${rawAudioKey} from S3...`);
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
        // -map 0:a is CRITICAL: it prevents FFmpeg from crashing if the audio file has embedded album art (which it treats as video)
        .addOptions([
          '-map 0:a',
          '-c:a aac',
          '-b:a 128k',
          '-f hls',
          '-hls_time 10', // 10 second chunks
          '-hls_list_size 0', // Keep all chunks in the playlist
          '-hls_segment_filename',
          path.join(outputDir, 'chunk_%03d.ts'),
        ])
        .output(path.join(outputDir, m3u8Filename))
        .on('end', () => resolve())
        .on('error', (err) => reject(err))
        .run();
    });

    // 4. Upload HLS files back to S3
    console.log(`Uploading HLS files to S3...`);
    const files = fs.readdirSync(outputDir);
    const s3OutputDir = `processed-tracks/${trackId}`;

    for (const file of files) {
      const filePath = path.join(outputDir, file);
      const isM3u8 = file.endsWith('.m3u8');

      await s3.send(
        new PutObjectCommand({
          Bucket: BUCKET,
          Key: `${s3OutputDir}/${file}`,
          Body: fs.createReadStream(filePath),
          ContentType: isM3u8 ? 'application/vnd.apple.mpegurl' : 'video/MP2T',
        }),
      );
    }

    const finalUrl = `https://${BUCKET}.s3.${process.env.AWS_REGION}.amazonaws.com/${s3OutputDir}/${m3u8Filename}`;

    // 5. Fire Success Webhook to Main App
    await axios.post(WEBHOOK_URL, {
      trackId,
      status: 'ready',
      audioUrl: finalUrl,
    });
  } catch (error: any) {
    console.error('Processing failed:', error);

    // Fire Failure Webhook
    await axios
      .post(WEBHOOK_URL, {
        trackId,
        status: 'failed',
        error: error.message,
      })
      .catch(() => console.error('Failed to send failure webhook'));

    throw error; // Let BullMQ handle retries
  } finally {
    // Cleanup Temp Files
    if (fs.existsSync(inputPath)) fs.unlinkSync(inputPath);
    if (fs.existsSync(outputDir))
      fs.rmSync(outputDir, { recursive: true, force: true });
  }
};
