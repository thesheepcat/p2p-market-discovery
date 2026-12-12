// satkas taker over the p2p-offers gRPC API (Unix socket).
//
// Keeps an order book in step with the network: reads the current books, then applies every change.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly):
//   node taker_grpc.ts --data-dir ~/.p2p-offers

import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

const MARKET = "KAS-BTC";
const repo = fileURLToPath(new URL("../../../", import.meta.url));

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

function connect(dataDir: string) {
  const def = protoLoader.loadSync(join(repo, "proto/api.proto"), {
    includeDirs: [join(repo, "crates/offer-node/proto")],
    keepCase: true, // snake_case field names, as in the .proto files
    oneofs: true, // NodeEvent.kind names the event type
    defaults: true, // empty lists as [] rather than missing
  });
  const api = grpc.loadPackageDefinition(def) as any;
  const client = new api.offers.api.v1.OfferNode(`unix:${resolve(dataDir)}/node.sock`, grpc.credentials.createInsecure());
  const auth = new grpc.Metadata();
  auth.set("authorization", readFileSync(join(dataDir, ".cookie"), "utf8").trim());
  return { client, auth };
}

/** Promise wrapper for a unary call. */
function call<T>(client: any, method: string, request: object, auth: grpc.Metadata): Promise<T> {
  return new Promise((ok, fail) => client[method](request, auth, (err: Error | null, res: T) => (err ? fail(err) : ok(res))));
}

function applyBook(orderbook: Orderbook, b: any) {
  const payload = JSON.parse(b.satkas_payload_json); // the satkas `server_ping` payload
  orderbook.replaceMaker(b.maker_pubkey_hex, payload.swap_endpoint, payload);
}

const { values: args } = parseArgs({ options: { "data-dir": { type: "string", default: join(homedir(), ".p2p-offers") } } });
const { client, auth } = connect(args["data-dir"]!);
const orderbook = new Orderbook();

const loadBook = async () => {
  const res: any = await call(client, "Offers", { market: MARKET }, auth);
  for (const b of res.books) applyBook(orderbook, b);
};

await call(client, "Subscribe", { market: MARKET }, auth);
// Open the event stream before reading the book, so no change is missed in between.
const events = client.Events({ market: MARKET }, auth);
events.on("data", (event: any) => {
  switch (event.kind) {
    case "book_added":
    case "book_updated":
      applyBook(orderbook, event[event.kind]);
      break;
    case "book_removed": // reason: CANCELLED, EXPIRED or EVICTED
      orderbook.dropMaker(event.book_removed.maker_pubkey_hex);
      break;
    case "lagged": // this client fell behind and missed events: reload the book
      loadBook();
      break;
  }
});
events.on("error", (err: grpc.ServiceError) => {
  if (err.code !== grpc.status.CANCELLED) console.error("event stream:", err.details);
});
await loadBook();
process.once("SIGINT", () => {
  events.cancel();
  client.close();
});
