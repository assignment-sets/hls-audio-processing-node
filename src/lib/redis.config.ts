import { Redis } from 'ioredis';

export const redisConfig = {
  host: process.env.REDIS_HOST || 'localhost',
  port: Number(process.env.REDIS_PORT) || 6379,
  // password: process.env.REDIS_PASSWORD,

  /**
   * CRITICAL FOR BULLMQ:
   * Tells the underlying ioredis driver not to throw errors during
   * long blocking periods when waiting for jobs.
   */
  maxRetriesPerRequest: null,

  // Smooth reconnection curve for container restarts
  retryStrategy(times: number) {
    return Math.min(times * 50, 2000);
  },
};

export const verifyRedisConnection = async (): Promise<void> => {
  console.log('⏳ Verifying Redis connection integrity...');

  // Create a temporary client just for the handshake
  const testClient = new Redis(redisConfig);

  try {
    const pingPromise = testClient.ping();
    const timeoutPromise = new Promise<never>((_, reject) =>
      setTimeout(
        () => reject(new Error('Timeout waiting for Redis PONG (3s)')),
        3000,
      ),
    );

    // Race the ping against a 3-second timeout
    const pong = await Promise.race([pingPromise, timeoutPromise]);

    if (pong !== 'PONG') {
      throw new Error(`Unexpected response from Redis handshake: ${pong}`);
    }

    console.log('✅ Redis connection verified successfully.');
  } catch (error: any) {
    console.error(
      '❌ CRITICAL: Redis Authentication or Connection failed on startup!',
    );
    throw error; // Intentionally fail bubble-up to crash the container early
  } finally {
    // Always disconnect the test client so we don't leak a connection on startup
    testClient.disconnect();
  }
};
