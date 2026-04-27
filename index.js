import http from "node:http";
import path from "node:path";

import express from "express";
import { Server } from "socket.io";

import { publisher, subscriber, redis } from "./radis-connection.js";

const CHECKBOX_SIZE = 100;
const CHECKBOX_STATE_KEY = "checkbox-state:v2";

const rateLimitingHashMap = new Map();

async function main() {
  const PORT = process.env.PORT ?? 8000;

  const app = express();
  const server = http.createServer(app);

  const io = new Server();
  io.attach(server);

  await subscriber.subscribe("internal-server:checkbox:change");
  subscriber.on("message", (channel, message) => {
    if (channel === "internal-server:checkbox:change") {
      const { index, checked } = JSON.parse(message);
      io.emit("server:checkbox:change", { index, checked });
    }
  });

  const getOrInitializeState = async () => {
    const existingState = await redis.get(CHECKBOX_STATE_KEY);
    if (existingState) return JSON.parse(existingState);

    // If no state exists, create, save, and return the default
    const initialState = new Array(CHECKBOX_SIZE).fill(false);
    await redis.set(CHECKBOX_STATE_KEY, JSON.stringify(initialState));
    return initialState;
  };

  // Socket IO Handler
  io.on("connection", (socket) => {
    console.log(`Socket connected`, { id: socket.id });

    socket.on("client:checkbox:change", async (data) => {
      console.log(`[socket:${socket.id}:client:checkbox:change]`, data);

      const lastOperationTime = rateLimitingHashMap.get(socket.id);
      if (lastOperationTime) {
        const lastOperationTime = rateLimitingHashMap.get(socket.id);
        if (lastOperationTime) {
          const timeElapsed = Date.now() - lastOperationTime;
          if (timeElapsed < 5.5 * 1000) {
            socket.emit("server:error", { error: `Please wait` });
            return;
          }
        }
      }
      rateLimitingHashMap.set(socket.id, Date.now());

      const remoteData = await getOrInitializeState();

      remoteData[data.index] = data.checked;

      await redis.set(CHECKBOX_STATE_KEY, JSON.stringify(remoteData));

      await publisher.publish(
        "internal-server:checkbox:change",
        JSON.stringify(data),
      );
    });
  });

  // Express handler
  app.use(express.static(path.resolve("./public")));
  app.get("/health", (req, res) => {
    res.json({ healthy: true });
  });

  app.get("/checkboxes", async (req, res) => {
    const checkboxes = await getOrInitializeState();
    res.json({ checkboxes });
  });

  server.listen(PORT, () => {
    console.log(`server is runing on http://localhost:${PORT}`);
  });
}

main();
