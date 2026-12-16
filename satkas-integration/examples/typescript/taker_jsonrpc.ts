// satkas taker over the p2p-market-discovery JSON-RPC API (WebSocket).
//
// Keeps a live list of the makers that are ONLINE: reads the current list, then applies every
// change. Prices and amounts are not on the network: ask a maker at its swap endpoint.
// The daemon needs `[jsonrpc] enabled = true`.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly), optionally only makers serving KAS->BTC:
//   node taker_jsonrpc.ts --data-dir ~/.p2p-market-discovery [--from KAS --to BTC]

import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import WebSocket from "ws";

/** The taker's view of who is online, keyed by maker public key. */
class OnlineMakers {
  makers = new Map<string, any>();

  put(pubkey: string, swapEndpoint: string, directions: { from_asset: string; to_asset: string }[], maker: any) {
    this.makers.set(pubkey, maker);
    const dirs = directions.map((d) => `${d.from_asset}->${d.to_asset}`).join(", ");
    console.log(`maker ${pubkey.slice(0, 12)}… at ${swapEndpoint}: ${dirs} (${this.makers.size} makers)`);
  }

  drop(pubkey: string, reason: string) {
    if (this.makers.delete(pubkey)) console.log(`maker ${pubkey.slice(0, 12)}… offline (${reason}) (${this.makers.size} makers)`);
  }
}

/** Minimal JSON-RPC 2.0 client over one WebSocket: replies go to their call, events to `onEvent`. */
class JsonRpc {
  private nextId = 1;
  private pending = new Map<number, { ok: (v: any) => void; fail: (e: Error) => void }>();
  private ws: WebSocket;
  onEvent: (event: any) => void = () => {};

  constructor(ws: WebSocket) {
    this.ws = ws;
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw.toString());
      if (msg.method === "event") return this.onEvent(msg.params.result);
      const waiter = this.pending.get(msg.id);
      if (!waiter) return;
      this.pending.delete(msg.id);
      // Error codes: -32602 invalid input, 1001 no peer on the makers topic, 1002 shutting down, 1003 internal, 1004 bootstrap node.
      msg.error ? waiter.fail(new Error(`${msg.error.code}: ${msg.error.message}`)) : waiter.ok(msg.result);
    });
  }

  static open(url: string, cookie: string | undefined): Promise<JsonRpc> {
    const ws = new WebSocket(url, { headers: cookie ? { authorization: cookie } : {} });
    return new Promise((ok, fail) => {
      ws.once("open", () => ok(new JsonRpc(ws)));
      ws.once("error", fail); // e.g. "Unexpected server response: 401" for a wrong cookie
    });
  }

  call(method: string, params: unknown = {}): Promise<any> {
    const id = this.nextId++;
    this.ws.send(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
    return new Promise((ok, fail) => this.pending.set(id, { ok, fail }));
  }

  close() {
    this.ws.close();
  }
}

/** The cookie, if the daemon wrote one (it may run with require_cookie = false). */
function readCookie(dataDir: string): string | undefined {
  const path = join(dataDir, ".cookie");
  return existsSync(path) ? readFileSync(path, "utf8").trim() : undefined;
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-market-discovery") },
    url: { type: "string", default: "ws://127.0.0.1:9470" },
    from: { type: "string" }, // only makers a taker can swap this asset away to
    to: { type: "string" }, // only makers a taker can receive this asset from
  },
});
// Empty fields match any asset.
const filter = { from_asset: args.from ?? "", to_asset: args.to ?? "" };
const rpc = await JsonRpc.open(args.url!, readCookie(args["data-dir"]!));
const online = new OnlineMakers();
const put = (m: any) => online.put(m.maker_pubkey_hex, m.swap_endpoint, m.directions, m);

const load = async () => {
  const { makers } = await rpc.call("onlineMakers", filter);
  for (const m of makers) put(m);
};

rpc.onEvent = (event) => {
  switch (event.kind) {
    case "maker_online":
    case "maker_updated":
      put(event.maker);
      break;
    case "maker_offline": // reason: announced, expired, evicted or no_longer_matches
      online.drop(event.maker_pubkey_hex, event.reason);
      break;
    case "lagged": // this client fell behind and missed events: reload the list
      load();
      break;
  }
};
// Subscribe to events before reading the list, so no change is missed in between.
await rpc.call("subscribeEvents", filter);
await load();
process.once("SIGINT", () => rpc.close());
