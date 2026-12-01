import type { GatewayDispatchEvents, GatewayDispatchPayload } from "discord-api-types/v10";
import { connectGateway, createReconnectableGateway, type GatewaySocket } from "./gateway";
import { createHttp } from "./http";
import eventHandlers, { type AnyHandler } from "./events";

const token = process.env.DISCORD_TOKEN;
if (!token) throw new Error("DISCORD_TOKEN environment variable not set.");

const botId = process.env.BOT_ID || "1";
const httpSocket = process.env.HTTP_SOCKET;
const wsSocket = process.env.WS_SOCKET;
if (!httpSocket || !wsSocket) {
  throw new Error("HTTP_SOCKET and WS_SOCKET environment variables must all be set.");
}

const intents = (1 << 0) | (1 << 9) | (1 << 15); // GUILDS | GUILD_MESSAGES | MESSAGE_CONTENT

const http = createHttp(token, httpSocket);
let runLoop = true;
let currentlyRunning = 0;

const eventMap: Partial<Record<GatewayDispatchEvents, AnyHandler[]>> = {};
for (const { event, handler } of eventHandlers) {
  (eventMap[event] ??= []).push(handler);
}

const setBotCommand = `SET_BOT ${botId} ${token} ${JSON.stringify({
  events: Object.keys(eventMap),
  event_config: { messages: { bot_messages: false } },
  intents,
})}`;

const gatewaySocket = await connectWithRetry(wsSocket);
const setBotReply = await gatewaySocket.sendRaw(setBotCommand);
if (!setBotReply.startsWith("OK")) throw new Error(`SET_BOT failed: ${setBotReply}`);
console.log(`bot ${botId} registered, events: ${Object.keys(eventMap).join(", ")}`);

// Commands keep working across a ws-proxy restart: the first write on a stale
// socket reconnects, replays SET_BOT, and retries the command.
const gateway = createReconnectableGateway({
  initial: gatewaySocket,
  connect: () => connectWithRetry(wsSocket),
  setBotCommand,
});

// Dedicated connection for the event loop. BLOCKING_GET_EVENT holds its
// connection until an event arrives, so keeping it separate leaves the command
// socket responsive. It must be registered too: registration lives on the
// proxy, so a fresh connection after a proxy restart is deaf until SET_BOT.
let blocking = await connectBlocking(wsSocket);

const shutdown = (signal: string) => {
  if (!runLoop) return;
  console.log(`Received ${signal}, shutting down...`);
  runLoop = false;
  gateway.close();
  blocking.close();
  gateway.unref();
  blocking.unref();
};
process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("unhandledRejection", (reason) => console.error("Unhandled Rejection:", reason));
process.on("uncaughtException", (err) => {
  console.error("Unhandled Exception:", err);
  shutdown("uncaughtException");
  process.exitCode = 1;
});

const MAX_CONCURRENT_HANDLERS = 512;

async function loop() {
  while (runLoop) {
    try {
      while (runLoop && currentlyRunning >= MAX_CONCURRENT_HANDLERS) await Bun.sleep(10);
      if (!runLoop) break;

      const line = await blocking.send("BLOCKING_GET_EVENT");
      if (!runLoop) break;
      if (line.startsWith("TIMEOUT") || line.startsWith("EMPTY")) continue;
      if (!line.startsWith("EVENT ")) {
        console.error("unexpected gateway response:", line);
        blocking.close();
        blocking = await connectBlocking(wsSocket!);
        continue;
      }

      const event = JSON.parse(line.slice("EVENT ".length)) as GatewayDispatchPayload;
      const handlers = eventMap[event.t as GatewayDispatchEvents];
      if (!handlers) {
        console.error("Event not handled:", event.t);
        continue;
      }

      for (const handler of handlers) {
        currentlyRunning++;
        void (async () => {
          try {
            await handler({ data: event.d, http, gateway });
          } catch (err) {
            console.error(`Error handling ${event.t}:`, err);
          } finally {
            currentlyRunning--;
          }
        })();
      }

      if (event.t === "GUILD_CREATE") {
        // GUILD_CREATE bursts would otherwise saturate the handler pool.
        await Bun.sleep(0.2);
      }
    } catch (err) {
      if (!runLoop) break;
      console.error("Error in event loop:", err);
      blocking.close();
      await Bun.sleep(500);
      if (!runLoop) break;
      blocking = await connectBlocking(wsSocket!);
    }
  }

  console.log("Loop stopped. Waiting for remaining handlers...");
  while (currentlyRunning > 0) await Bun.sleep(100);
  console.log("All clear. Exiting.");
}

async function connectBlocking(path: string): Promise<GatewaySocket> {
  const socket = await connectWithRetry(path);
  const reply = await socket.sendRaw(setBotCommand);
  if (!reply.startsWith("OK")) {
    socket.close();
    throw new Error(`SET_BOT failed: ${reply}`);
  }
  return socket;
}

async function connectWithRetry(path: string): Promise<GatewaySocket> {
  for (let delay = 250; runLoop; delay = Math.min(delay * 2, 5_000)) {
    try {
      return await connectGateway(path, botId!);
    } catch (err) {
      if (!runLoop) break;
      console.error(`${path} not ready (${(err as Error).message}), retrying...`);
      await Bun.sleep(delay);
    }
  }
  throw new Error("shutdown while connecting");
}

await loop();
