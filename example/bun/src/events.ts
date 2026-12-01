import type {
  GatewayDispatchEvents,
  GatewayDispatchPayload,
} from "discord-api-types/v10";
import type { Http } from "./http";

/** Bot-scoped gateway commands, e.g. `gateway.send("WATCHED MESSAGE_CHANNELS SET ...")`. */
export interface Gateway {
  send(command: string): Promise<string>;
}

export type AnyHandler = (ctx: {
  data: any;
  http: Http;
  gateway: Gateway;
}) => Promise<void> | void;

/**
 * `GatewayDispatchEvents` is a string enum, so plain literals are not
 * assignable to it. Inferring `K` from `event` first and typing the handler
 * afterwards gives each handler its exact `data` type without casting.
 */
export function defineEvent<K extends GatewayDispatchEvents>(def: {
  event: K;
  handler: (ctx: {
    data: Extract<GatewayDispatchPayload, { t: K }>["d"];
    http: Http;
    gateway: Gateway;
  }) => Promise<void> | void;
}) {
  return def;
}

const eventHandlers = [
  defineEvent({
    event: "MESSAGE_CREATE" as GatewayDispatchEvents.MessageCreate,
    handler: async ({ data, http, gateway }) => {
      const content = data.content?.trim() ?? "";
      const reply = (text: string) =>
        http.post(`/api/v10/channels/${data.channel_id}/messages`, { content: text });

      if (content === "!ping") {
        const msg = await reply(`pong 🏓`);
        console.log("replied to !ping, message id:", msg.id);
        return;
      }

      // Push channel filtering into the gateway so MESSAGE_* events from other
      // channels never cross the socket at all.
      if (content === "!only-watch-here") {
        if (!data.guild_id) {
          await reply("only works in a server, not in DMs.");
          return;
        }
        const res = await gateway.send(
          `WATCHED MESSAGE_CHANNELS SET ${data.guild_id} ${data.channel_id}`,
        );
        await reply(
          res === "OK"
            ? `watching only this channel now — other channels in this guild are filtered out at the gateway. ` +
            `Type \`!watch-all-here\` (in this channel) to undo.`
            : `gateway said: ${res}`,
        );
        return;
      }

      if (content === "!watch-all-here") {
        if (!data.guild_id) {
          await reply("only works in a server, not in DMs.");
          return;
        }
        const res = await gateway.send(`WATCHED MESSAGE_CHANNELS DEL ${data.guild_id}`);
        await reply(
          res === "OK" ? "back to watching every channel in this guild." : `gateway said: ${res}`,
        );
        return;
      }

      if (content === "!unwatch-all") {
        const res = await gateway.send(`WATCHED MESSAGE_CHANNELS RESET`);
        await reply(
          res === "OK" ? "back to watching every channel in this guild." : `gateway said: ${res}`,
        );
        return;
      }
    },
  }),
  defineEvent({
    event: "INTERACTION_CREATE" as GatewayDispatchEvents.InteractionCreate,
    handler: async ({ data, http }) => {
      await http.post(`/api/v10/interactions/${data.id}/${data.token}/callback`, {
        type: 4, // CHANNEL_MESSAGE_WITH_SOURCE
        data: { content: "pong 🏓", flags: 64 },
      });

      const form = new FormData();
      form.append(
        "payload_json",
        JSON.stringify({
          content: "here's a 1mb file for you",
          flags: 64, // ephemeral
          attachments: [{ id: 0, filename: "1mb.bin" }],
        }),
      );
      form.append("files[0]", new Blob([new Uint8Array(1024 * 1024)], { type: "application/octet-stream" }), "1mb.bin");
      await http.post(`/api/v10/webhooks/${data.application_id}/${data.token}`, form);
    },
  }),
  defineEvent({
    event: "GUILD_CREATE" as GatewayDispatchEvents.GuildCreate,
    handler: async ({ data, http }) => {
      console.log(`Joined guild ${data.name}!`);
      return;
    }
  }),
];

export default eventHandlers;
