import { GetObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
import fs from 'fs';
import path from 'path';
import { pipeline } from 'stream/promises';
import crypto from 'crypto';
import { getS3Client } from './lib/s3.client';
import { spawn } from 'child_process';

// Standard 3-rung audio ABR ladder
const BITRATE_LADDER = ['64k', '128k', '256k'];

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
    // 1. Setup temp directories. Pre-create one subfolder per rung
    // (stream_0, stream_1, stream_2) since older ffmpeg builds won't
    // auto-create the %v segment directories.
    if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });
    BITRATE_LADDER.forEach((_, i) => {
      fs.mkdirSync(path.join(outputDir, `stream_${i}`), { recursive: true });
    });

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

    // 3. Transcode to Adaptive Bitrate HLS
    //
    // KEY IDEA: ffmpeg decodes the source audio ONCE. Every extra
    // "-map 0:a -c:a:N aac -b:a:N <rate>" triplet just points another
    // independent AAC encoder at that same decoded stream, all inside
    // one process.
    console.log(
      `Transcoding to adaptive bitrate HLS (${BITRATE_LADDER.join(', ')})...`,
    );

    const masterPlaylist = 'master.m3u8';
    // "a:0 a:1 a:2" -> one entry per mapped audio output stream, in order.
    const streamMap = BITRATE_LADDER.map((_, i) => `a:${i}`).join(' ');

    const args: string[] = ['-y', '-i', inputPath];

    BITRATE_LADDER.forEach((bitrate, i) => {
      args.push('-map', '0:a', `-c:a:${i}`, 'aac', `-b:a:${i}`, bitrate);
    });

    args.push(
      '-threads',
      '2', // Hard cap CPU utilization per FFmpeg instance to avoid starvation
      '-f',
      'hls',
      '-hls_time',
      '10',
      '-hls_list_size',
      '0',
      '-hls_flags',
      'independent_segments',
      '-hls_segment_filename',
      path.join(outputDir, 'stream_%v', 'chunk_%03d.ts'),
      '-master_pl_name',
      masterPlaylist,
      '-var_stream_map',
      streamMap,
      path.join(outputDir, 'stream_%v', 'playlist.m3u8'),
    );

    await new Promise<void>((resolve, reject) => {
      const proc = spawn(ffmpegInstaller.path, args);

      let stderr = '';
      proc.stderr.on('data', (chunk) => {
        stderr += chunk.toString();
      });

      proc.on('error', reject);
      proc.on('close', (code) => {
        if (code === 0) resolve();
        else
          reject(
            new Error(
              `ffmpeg exited with code ${code}: ${stderr.slice(-2000)}`,
            ),
          );
      });
    });

    // 4. Upload everything (master playlist, per-rung playlists, segments)
    console.log(`Uploading HLS files to S3...`);
    const s3OutputDir = `processed-tracks/${trackId}`;

    // Walk outputDir recursively: master.m3u8 + stream_N.m3u8 sit at the
    // root, segments live under stream_N/ subfolders.
    const collectFiles = (dir: string, base = ''): string[] =>
      fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
        const relPath = path.join(base, entry.name);
        return entry.isDirectory()
          ? collectFiles(path.join(dir, entry.name), relPath)
          : [relPath];
      });

    const files = collectFiles(outputDir);

    // Bulk uploads with a safety batch limit of 5 to maximize throughput without overloading network sockets
    const BATCH_SIZE = 5;

    for (let i = 0; i < files.length; i += BATCH_SIZE) {
      const batchFiles = files.slice(i, i + BATCH_SIZE);

      const uploadPromises = batchFiles.map((relFile) => {
        const filePath = path.join(outputDir, relFile);
        const isM3u8 = relFile.endsWith('.m3u8');
        const s3Key = `${s3OutputDir}/${relFile.split(path.sep).join('/')}`;

        return s3.send(
          new PutObjectCommand({
            Bucket: BUCKET,
            Key: s3Key,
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
    const finalUrl = `https://${BUCKET}.s3.${process.env.AWS_REGION}.amazonaws.com/${s3OutputDir}/${masterPlaylist}`;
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
