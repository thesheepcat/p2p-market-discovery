// satkas taker over the p2p-offers JSON-RPC API (WebSocket).
//
// Keeps an order book in step with the network: reads the current books, then applies every change.
// The daemon needs `[jsonrpc] enabled = true`.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly):
//   node taker_jsonrpc.ts --data-dir ~/.p2p-offers

import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import WebSocket from "ws";

const MARKET = "KAS-BTC";

/** Stand-in for the satkas Orderbook: same two methods. */
class Orderbook {
  makers = new Map<string, any>();

  replaceMaker(pubkey: string, swapEndpoint: string, payload: any) {
    this.makers.set(pubkey, payload);
    console.log(`maker ${pubkey.slice(0, 12)}… at ${swapEndpoint}: sat2kas=${JSON.stringify(payload.sat2kas)} (${this.makers.size} makers)`);
  }

  dropMaker(pubkey: string) {
    this.makers.delete(pubkey);
    console.log(`maker ${pubkey.slice(0, 12)}… gone (${this.makers.size} makers)`);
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
      msg.error ? waiter.fail(new Error(`${msg.error.code}: ${msg.error.message}`)) : waiter.ok(msg.result);
    });
  }

  static open(url: string, cookie: string): Promise<JsonRpc> {
    const ws = new WebSocket(url, { headers: { authorization: cookie } });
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

function applyBook(orderbook: Orderbook, book: any) {
  // `satkas_payload` is the satkas `server_ping` payload.
  orderbook.replaceMaker(book.maker_pubkey_hex, book.swap_endpoint, book.satkas_payload);
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-offers") },
    url: { type: "string", default: "ws://127.0.0.1:9470" },
  },
});
const cookie = readFileSync(join(args["data-dir"]!, ".cookie"), "utf8").trim();
const rpc = await JsonRpc.open(args.url!, cookie);
const orderbook = new Orderbook();

const loadBook = async () => {
  const { books } = await rpc.call("offers", { market: MARKET });
  for (const book of books) applyBook(orderbook, book);
};

rpc.onEvent = (event) => {
  switch (event.kind) {
    case "book_added":
    case "book_updated":
      applyBook(orderbook, event.book);
      break;
    case "book_removed": // reason: cancelled, expired or evicted
      orderbook.dropMaker(event.maker_pubkey_hex);
      break;
    case "lagged": // this client fell behind and missed events: reload the book
      loadBook();
      break;
  }
};
await rpc.call("subscribe", { market: MARKET });
// Subscribe to events before reading the book, so no change is missed in between.
await rpc.call("subscribeEvents", { market: MARKET });
await loadBook();
process.once("SIGINT", () => rpc.close());
