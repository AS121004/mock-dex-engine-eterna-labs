import { Worker } from "bullmq";
import { PrismaClient } from "@prisma/client";
import { MockDexRouter } from "./services/mockDex";
import Redis from "ioredis"; // Default import for the class
import type { RedisOptions } from "ioredis"; // Type import
import dotenv from "dotenv";

dotenv.config();

const prisma = new PrismaClient();
const dexRouter = new MockDexRouter();

// ----------------------------------------------------
// Type-Safe Redis Connection Configuration
// ----------------------------------------------------

const redisHost = process.env.REDIS_HOST || "localhost";
const redisPort = Number(process.env.REDIS_PORT) || 6379;
const redisPassword = process.env.REDIS_PASSWORD;

// We build the config object dynamically to avoid "undefined" type errors
const connectionConfig: RedisOptions = {
  host: redisHost,
  port: redisPort,
  maxRetriesPerRequest: null,
};

// Only add password if it exists (Fixes the "undefined" error)
if (redisPassword) {
  connectionConfig.password = redisPassword;
}

// Only add TLS if connecting to Upstash
if (redisHost.includes("upstash")) {
  connectionConfig.tls = {};
}

// ----------------------------------------------------
// Redis Connection (for publishing updates)
// ----------------------------------------------------

// 1. Used for publishing updates
const redisConnection = new Redis(connectionConfig);

// Helper to update DB and notify WebSocket clients
const updateStatus = async (orderId: string, status: string, data?: any) => {
  // 1. Update Database
  await prisma.order.update({
    where: { id: orderId },
    data: { status, ...data },
  });

  // 2. Publish to Redis channel
  await redisConnection.publish(
    `order:${orderId}`,
    JSON.stringify({ status, ...data })
  );
};

// ----------------------------------------------------
// The Queue Worker
// ----------------------------------------------------

export const orderWorker = new Worker(
  "orderQueue",
  async (job) => {
    const { orderId, pair, amount } = job.data;

    try {
      console.log(`Processing order: ${orderId}`);

      // Step 1: Routing (Compare prices)
      await updateStatus(orderId, "routing");
      const raydium = await dexRouter.getRaydiumQuote(pair, amount);
      const meteora = await dexRouter.getMeteoraQuote(pair, amount);

      const bestRoute = raydium.price > meteora.price ? raydium : meteora;

      await prisma.order.update({
        where: { id: orderId },
        data: {
          logs: [
            `Checked Raydium: ${raydium.price.toFixed(4)}`,
            `Checked Meteora: ${meteora.price.toFixed(4)}`,
            `Selected: ${bestRoute.dex}`,
          ],
        },
      });

      // Step 2: Building
      await updateStatus(orderId, "building");
      await new Promise((r) => setTimeout(r, 1000));

      // Step 3: Submitted
      await updateStatus(orderId, "submitted");

      // Step 4: Execution
      const result = await dexRouter.executeSwap(bestRoute.dex, amount);

      // Step 5: Confirmed
      await updateStatus(orderId, "confirmed", {
        txHash: result.txHash,
        price: bestRoute.price,
      });
      console.log(`Order ${orderId} confirmed via ${bestRoute.dex}`);
    } catch (error: any) {
      console.error(`Order ${orderId} failed:`, error);
      await updateStatus(orderId, "failed", { logs: [error.message] });
    }
  },
  {
    connection: connectionConfig,
    concurrency: 10,
    limiter: { max: 100, duration: 60000 },
  }
);
