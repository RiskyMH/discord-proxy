/**
 * The gateway proxy's line protocol over Bun.connect({ unix }).
 *
 *   -> 7 SET_BOT 123 <token> {"events":[...]}   sendRaw: global commands
 *   <- 7 OK
 *   -> 8 BLOCKING_GET_EVENT                      send: bot-scoped, blocks this connection
 *   <- 8 EVENT {"t":"MESSAGE_CREATE","d":{...}}
 *
 * You pick the correlation id, so pairing responses with requests is just a Map
 * lookup. BLOCKING_GET_EVENT holds its connection until an event arrives, so use
 * a dedicated connection for the event loop — commands stay responsive on others.
 */

const SPACE_CHAR_CODE = " ".charCodeAt(0);

export interface GatewaySocket {
  /** Bot-scoped command: "<id> <bot_id> <command>". */
  send(command: string): Promise<string>;
  /** Global command without the bot id (SET_BOT, LIST_BOTS). */
  sendRaw(command: string): Promise<string>;
  close(): void;
  /** Stop keeping the process alive — call only during shutdown cleanup. */
  unref(): void;
}

export async function connectGateway(path: string, botId: string): Promise<GatewaySocket> {
  // One decoder per socket. A shared streaming decoder carries a partial
  // multibyte sequence across connections, corrupting a reply on another
  // socket when a UTF-8 codepoint is split across two chunks.
  const decoder = new TextDecoder();
  const pending = new Map<number, { resolve: (p: string) => void; reject: (e: Error) => void }>();
  let nextId = 1;
  let buffer = "";
  // Byte offset to resume newline scanning from across chunks. Without this,
  // each chunk rescans the whole partial line — O(n²) for large payloads like
  // GUILD_CREATE (533 KB arrives in ~67 × 8 KB chunks).
  let scanFrom = 0;
  let dead: Error | null = null;

  const write = (command: string) => {
    if (dead) return Promise.reject(dead);
    const id = nextId++;
    return new Promise<string>((resolve, reject) => {
      pending.set(id, { resolve, reject });
      socket.write(`${id} ${command}\n`);
    });
  };

  const socket = await Bun.connect({
    unix: path,
    socket: {
      data(_socket, chunk) {
        buffer += decoder.decode(chunk, { stream: true });
        let start = 0;
        for (; ;) {
          const nl = buffer.indexOf("\n", scanFrom);
          if (nl === -1) {
            scanFrom = buffer.length;
            break;
          }
          const lineStart = start;
          let space = lineStart;
          while (space < nl && buffer.charCodeAt(space) !== SPACE_CHAR_CODE) space++;
          start = nl + 1;
          // Advance the scan cursor for *every* line before deciding whether to
          // handle it. The `continue` branches below (malformed line, or a late
          // reply for an already-settled/cancelled request) must not re-scan the
          // same newline: doing so re-reads the same malformed line and spins
          // forever at 100% CPU.
          scanFrom = start;
          if (space === nl) continue;
          const id = parseInt(buffer.slice(lineStart, space), 10);
          const waiter = pending.get(id);
          if (!waiter) continue;
          pending.delete(id);
          waiter.resolve(buffer.slice(space + 1, nl).trim());
        }
        if (start > 0) {
          buffer = buffer.slice(start);
          scanFrom -= start;
        }
      },
      close() {
        dead ??= new Error(`gateway connection to ${path} closed`);
        for (const waiter of pending.values()) waiter.reject(dead);
        pending.clear();
      },
      error(_socket, err) {
        dead ??= err;
        for (const waiter of pending.values()) waiter.reject(dead);
        pending.clear();
      },
    },
  });

  // Sockets stay ref'd while running: if EVERY handle is unref'd (both sockets
  // + the stats interval) while the loop parks on BLOCKING_GET_EVENT, Bun has
  // no ref'd handle to park on and busy-spins at 100% CPU. unref() is applied
  // at shutdown instead, so an idle socket cannot hold the process open.

  return {
    send: (command) => write(`${botId} ${command}`),
    sendRaw: write,
    close: () => {
      dead ??= new Error(`gateway connection to ${path} closed by client`);
      // Reject in-flight commands here instead of waiting for the peer to
      // close: a parked BLOCKING_GET_EVENT must unwind during shutdown even
      // if the proxy is slow.
      for (const waiter of pending.values()) waiter.reject(dead);
      pending.clear();
      socket.end();
    },
    unref: () => socket.unref(),
  };
}

export interface ReconnectableGatewayOptions {
  /** An already-connected, already-registered socket to use first. */
  initial: GatewaySocket;
  /** Open a fresh socket (the caller decides how to retry the connection). */
  connect: () => Promise<GatewaySocket>;
  /** SET_BOT command replayed after every reconnect to re-register the bot. */
  setBotCommand: string;
}

/**
 * A command gateway that survives ws-proxy restarts: if the socket is actually
 * closed, reopen it, replay SET_BOT, and retry the command once. Concurrent
 * callers share one reconnect so a burst of commands can't re-register twice.
 * Only real socket death triggers this — a merely slow reply is left alone.
 */
export function createReconnectableGateway(opts: ReconnectableGatewayOptions): GatewaySocket {
  let current = opts.initial;
  let reconnecting: Promise<void> | null = null;
  let unrefed = false;
  let closed = false;
  // The replacement socket before it becomes `current`. close() must reach it
  // too, or a shutdown mid-connect leaves a live handle (and a fresh SET_BOT).
  let pendingNext: GatewaySocket | undefined;

  const closedError = () => new Error("reconnectable gateway closed by client");

  const ensureReconnected = (failed: GatewaySocket): Promise<void> => {
    if (closed) return Promise.resolve();
    if (current !== failed) return Promise.resolve();
    if (!reconnecting) {
      reconnecting = (async () => {
        failed.close();
        const next = await opts.connect();
        if (closed) {
          next.close();
          return;
        }
        pendingNext = next;
        let reply: string;
        try {
          reply = await next.sendRaw(opts.setBotCommand);
        } catch (err) {
          // A transport error rejects rather than returning a non-OK reply.
          // Release the replacement socket here too, or every later send
          // churns another unclosed connection.
          next.close();
          if (pendingNext === next) pendingNext = undefined;
          throw err;
        }
        if (!reply.startsWith("OK")) {
          next.close();
          if (pendingNext === next) pendingNext = undefined;
          throw new Error(`SET_BOT failed after reconnect: ${reply}`);
        }
        // shutdown may have unrefed the old socket while this connect was in
        // flight; the replacement must not become the handle that keeps the
        // process alive after the event loop drains.
        if (unrefed) next.unref();
        current = next;
        pendingNext = undefined;
      })().finally(() => {
        reconnecting = null;
      });
    }
    return reconnecting;
  };

  const run = (command: string, raw: boolean): Promise<string> => {
    if (closed) return Promise.reject(closedError());
    const failed = current;
    let first: Promise<string>;
    try {
      first = raw ? failed.sendRaw(command) : failed.send(command);
    } catch (err) {
      first = Promise.reject(err);
    }
    return first.catch(async () => {
      if (closed) throw closedError();
      await ensureReconnected(failed);
      if (closed) throw closedError();
      const next = current;
      return raw ? next.sendRaw(command) : next.send(command);
    });
  };

  return {
    send: (command) => run(command, false),
    sendRaw: (command) => run(command, true),
    close: () => {
      if (closed) return; // idempotent
      closed = true;
      current.close();
      pendingNext?.close();
      pendingNext = undefined;
    },
    unref: () => {
      unrefed = true;
      current.unref();
    },
  };
}
