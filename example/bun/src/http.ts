/**
 * Discord REST through the http proxy's unix socket: an ordinary fetch with
 * a `unix` option instead of TCP. Rate limiting and the global-429 cooldown
 * are enforced by the proxy, but it never retries — 429s pass straight
 * through and retry policy lives with the client.
 *
 * Server errors (5xx) are retried once for idempotent methods (GET/HEAD/
 * OPTIONS/DELETE). That covers both transport hiccups between the proxy and
 * Cloudflare (the proxy returns 502 with `x-proxy-error: upstream_transport`)
 * and real 5xx responses from Discord. Methods with a body are returned to
 * the caller so it can decide whether a retry is safe.
 */

export interface Http {
  get(path: string): Promise<any>;
  delete(path: string): Promise<any>;
  put(path: string, body?: unknown): Promise<any>;
  post(path: string, body?: unknown): Promise<any>;
  patch(path: string, body?: unknown): Promise<any>;
}

export function createHttp(token: string, socket: string): Http {
  const request = async (method: string, path: string, body?: unknown) => {
    const isform = body instanceof FormData;
    const init: BunFetchRequestInit = {
      method,
      unix: socket,
      headers: {
        authorization: `Bot ${token}`,
        ...(isform ? {} : { "content-type": "application/json" }),
      },
      body: isform ? body : JSON.stringify(body),
    };

    const idempotent =
      method === "GET" || method === "HEAD" || method === "OPTIONS" || method === "DELETE";
    let res = await fetch(`http://discord.com${path}`, init);
    if (idempotent && res.status >= 500 && res.status <= 599) {
      res = await fetch(`http://discord.com${path}`, init);
    }
    if (!res.ok) throw new Error(`${method} ${path} -> ${res.status}: ${await res.text()}`);
    // Callers read fields straight off the result (e.g. `msg.id`), so return
    // the parsed body, not the Response. Empty bodies (204) become null; a
    // non-JSON success body is still returned as text.
    const text = await res.text();
    if (!text) return null;
    try {
      return JSON.parse(text);
    } catch {
      return text;
    }
  };

  return {
    post: (path, body) => request("POST", path, body),
    get: (path) => request("GET", path),
    delete: (path) => request("DELETE", path),
    put: (path, body) => request("PUT", path, body),
    patch: (path, body) => request("PATCH", path, body),
  };
}
