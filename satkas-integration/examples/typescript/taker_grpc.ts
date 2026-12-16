// satkas taker over the p2p-market-discovery gRPC API (Unix socket).
//
// Keeps a live list of the makers that are ONLINE: reads the current list, then applies every
// change. Prices and amounts are not on the network: ask a maker at its swap endpoint.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly), optionally only makers serving KAS->BTC:
//   node taker_grpc.ts --data-dir ~/.p2p-market-discovery [--from KAS --to BTC]

import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";

const repo = fileURLToPath(new URL("../../../", import.meta.url));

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

/** The cookie, if the daemon wrote one (it may run with require_cookie = false). */
function readCookie(dataDir: string): string | undefined {
  const path = join(dataDir, ".cookie");
  return existsSync(path) ? readFileSync(path, "utf8").trim() : undefined;
}

function connect(dataDir: string) {
  const def = protoLoader.loadSync(join(repo, "proto/api.proto"), {
    includeDirs: [join(repo, "crates/discovery-node/proto")],
    keepCase: true, // snake_case field names, as in the .proto files
    oneofs: true, // NodeEvent.kind names the event type
    defaults: true, // empty lists as [] rather than missing
    enums: String, // MakerWentOffline.reason as its name
  });
  const api = grpc.loadPackageDefinition(def) as any;
  const client = new api.makers.api.v1.Node(`unix:${resolve(dataDir)}/node.sock`, grpc.credentials.createInsecure());
  const auth = new grpc.Metadata();
  const cookie = readCookie(dataDir);
  if (cookie) auth.set("authorization", cookie);
  return { client, auth };
}

/** Promise wrapper for a unary call. */
function call<T>(client: any, method: string, request: object, auth: grpc.Metadata): Promise<T> {
  return new Promise((ok, fail) => client[method](request, auth, (err: Error | null, res: T) => (err ? fail(err) : ok(res))));
}

function put(online: OnlineMakers, m: any) {
  online.put(m.maker_pubkey_hex, m.announcement.swap_endpoint, m.announcement.directions, m);
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-market-discovery") },
    from: { type: "string" }, // only makers a taker can swap this asset away to
    to: { type: "string" }, // only makers a taker can receive this asset from
  },
});
// Empty fields match any asset.
const filter = { from_asset: args.from ?? "", to_asset: args.to ?? "" };
const { client, auth } = connect(args["data-dir"]!);
const online = new OnlineMakers();

const load = async () => {
  const res: any = await call(client, "OnlineMakers", { filter }, auth);
  for (const m of res.makers) put(online, m);
};

// Open the event stream before reading the list, so no change is missed in between.
const events = client.Events({ filter }, auth);
events.on("data", (event: any) => {
  switch (event.kind) {
    case "maker_online":
    case "maker_updated":
      put(online, event[event.kind]);
      break;
    case "maker_offline": // reason: ANNOUNCED, EXPIRED, EVICTED or NO_LONGER_MATCHES
      online.drop(event.maker_offline.maker_pubkey_hex, event.maker_offline.reason);
      break;
    case "lagged": // this client fell behind and missed events: reload the list
      load();
      break;
  }
});
events.on("error", (err: grpc.ServiceError) => {
  if (err.code !== grpc.status.CANCELLED) console.error("event stream:", err.details);
});
await load();
process.once("SIGINT", () => {
  events.cancel();
  client.close();
});
