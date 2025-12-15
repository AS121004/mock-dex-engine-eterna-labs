import Fastify from "fastify";
import websocket from "@fastify/websocket";
import cors from "@fastify/cors";
import { Queue } from "bullmq";
import { PrismaClient } from "@prisma/client";
import Redis from "ioredis";
import dotenv from "dotenv";

dotenv.config();

const fastify = Fastify({ logger: true });
const prisma = new PrismaClient();

// ----------------------------------------------------
// Redis Connection Config (Reused logic for consistency)
// ----------------------------------------------------
const redisHost = process.env.REDIS_HOST || "localhost";
const redisPort = Number(process.env.REDIS_PORT) || 6379;
const redisPassword = process.env.REDIS_PASSWORD;

const connectionConfig = {
  host: redisHost,
  port: redisPort,
  maxRetriesPerRequest: null,
  ...(redisHost.includes("upstash") ? { tls: {} } : {}),
  ...(redisPassword ? { password: redisPassword } : {}),
};

// Queue for adding new jobs (Producers only need connection)
const orderQueue = new Queue("orderQueue", { connection: connectionConfig });

// Redis Subscriber (Dedicated connection for WebSocket listeners)
const redisSubscriber = new Redis(connectionConfig);

// Register Plugins
fastify.register(cors);
fastify.register(websocket);

// ----------------------------------------------------
// API Routes
// ----------------------------------------------------

// 1. POST: Create New Order
fastify.post("/api/orders/execute", async (request: any, reply) => {
  const { tokenIn, tokenOut, amount } = request.body;

  if (!tokenIn || !tokenOut || !amount) {
    return reply.status(400).send({ error: "Missing required fields" });
  }

  try {
    // A. Create Database Record
    const order = await prisma.order.create({
      data: {
        type: "MARKET",
        side: "SELL",
        tokenIn,
        tokenOut,
        amount,
        status: "pending",
      },
    });

    // B. Add to BullMQ Queue
    await orderQueue.add("execute-order", {
      orderId: order.id,
      pair: `${tokenIn}-${tokenOut}`,
      amount,
    });

    // Return the ID so client can subscribe to WebSocket
    return reply.send({ orderId: order.id, status: "queued" });
  } catch (err) {
    fastify.log.error(err);
    return reply.status(500).send({ error: "Internal Server Error" });
  }
});

// 2. WebSocket: Stream Order Updates
fastify.register(async (fastify) => {
  fastify.get(
    "/ws/orders/:orderId",
    { websocket: true },
    (connection, req: any) => {
      const { orderId } = req.params;
      console.log(`Client connected for order: ${orderId}`);

      // Subscribe to the specific channel for this order
      const channel = `order:${orderId}`;

      // We need a local subscriber listener function
      const messageHandler = (chn: string, message: string) => {
        if (chn === channel) {
          connection.socket.send(message);
        }
      };

      // Attach listener
      redisSubscriber.subscribe(channel);
      redisSubscriber.on("message", messageHandler);

      // Cleanup on disconnect
      connection.socket.on("close", () => {
        redisSubscriber.unsubscribe(channel);
        redisSubscriber.removeListener("message", messageHandler);
      });
    }
  );
});

// ----------------------------------------------------
// Start Server
// ----------------------------------------------------
const start = async () => {
  try {
    await fastify.listen({ port: 3000, host: "0.0.0.0" });
    console.log("Server running at http://localhost:3000");

    // Start the Worker in the background
    // In production, this would be a separate process
    require("./worker");
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();
