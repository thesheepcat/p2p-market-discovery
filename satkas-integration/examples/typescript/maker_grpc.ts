// satkas maker over the p2p-market-discovery gRPC API (Unix socket).
//
// Announces "I'm ONLINE" (a signed MakerOnline: the swap directions served and the swap endpoint)
// every 60 seconds, and "I'm OFFLINE" (a signed MakerOffline) on Ctrl+C or SIGTERM. Prices and
// amounts are not published: takers ask the maker directly at its swap endpoint.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly):
//   node maker_grpc.ts --data-dir ~/.p2p-market-discovery --secret-hex <satkas node key> --swap-endpoint <swap server> \
//       --swap-type kas2btc --swap-type btc2kas

import { createHash, randomBytes } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { schnorr } from "@noble/curves/secp256k1.js";
import protobuf from "protobufjs";

const TTL_MS = 180_000; // the node refuses announcements that live longer than 3 minutes
const REFRESH_MS = 60_000; // re-announce well before expiry; the node does not decide this, the maker does
const ONLINE_DOMAIN = Buffer.from("makers-online/v1/online\0");
const OFFLINE_DOMAIN = Buffer.from("makers-online/v1/offline\0");

const makersProto = fileURLToPath(new URL("../../../crates/discovery-node/proto/makers.proto", import.meta.url));

// ---- signing ------------------------------------------------------------------------------------

const makers = protobuf.loadSync(makersProto); // field names become camelCase
const MakerOnline = makers.lookupType("makers.v1.MakerOnline");
const MakerOffline = makers.lookupType("makers.v1.MakerOffline");
const Envelope = makers.lookupType("makers.v1.Envelope");

/** A swap direction from the taker's side: ["KAS", "BTC"] means a taker can swap KAS into BTC. */
type Direction = [from: string, to: string];

/**
 * satkas swap type -> network swap direction, seen from the taker's side: kas2btc means "a taker
 * swaps KAS into BTC with this maker". The same table as satkas
 * (satkas/core/p2p/discovery_client.py). LN is the asset code for Lightning.
 */
const SWAP_TYPE_DIRECTION: Record<string, Direction> = {
  kas2btc: ["KAS", "BTC"],
  btc2kas: ["BTC", "KAS"],
  kas2sat: ["KAS", "LN"],
  sat2kas: ["LN", "KAS"],
};

/** BIP340 Schnorr signature over SHA-256(domain || body), with the satkas node key. */
function sign(secret: Uint8Array, domain: Buffer, body: Uint8Array): Uint8Array {
  const digest = createHash("sha256").update(domain).update(body).digest();
  return schnorr.sign(digest, secret);
}

/** A signed Envelope saying "I'm ONLINE": the directions served and where takers reach the maker. */
function signedOnline(secret: Uint8Array, swapEndpoint: string, directions: Direction[]): Uint8Array {
  const now = Date.now();
  const body = MakerOnline.encode(
    MakerOnline.fromObject({
      version: 1,
      keyType: "SECP256K1_SCHNORR",
      makerPubkey: schnorr.getPublicKey(secret), // 32-byte x-only key
      createdAtMs: now,
      expiresAtMs: now + TTL_MS,
      sequence: now, // strictly increasing: the creation time in ms
      directions: directions.map(([fromAsset, toAsset]) => ({ fromAsset, toAsset })),
      swapEndpoint,
      trustProofs: [], // placeholder for a future proof of trust (PoW, bond, ...): empty for now
    }),
  ).finish();
  return Envelope.encode({ online: { body, signature: sign(secret, ONLINE_DOMAIN, body) } }).finish();
}

/** A signed Envelope saying "I'm OFFLINE": every node drops the maker at once. */
function signedOffline(secret: Uint8Array): Uint8Array {
  const now = Date.now();
  const body = MakerOffline.encode(
    MakerOffline.fromObject({
      version: 1,
      keyType: "SECP256K1_SCHNORR",
      makerPubkey: schnorr.getPublicKey(secret),
      createdAtMs: now,
      sequence: now, // greater than the last MakerOnline's sequence
    }),
  ).finish();
  return Envelope.encode({ offline: { body, signature: sign(secret, OFFLINE_DOMAIN, body) } }).finish();
}

// ---- gRPC ---------------------------------------------------------------------------------------

const repo = fileURLToPath(new URL("../../../", import.meta.url));

/** The cookie, if the daemon wrote one (it may run with require_cookie = false). */
function readCookie(dataDir: string): string | undefined {
  const path = join(dataDir, ".cookie");
  return existsSync(path) ? readFileSync(path, "utf8").trim() : undefined;
}

function connect(dataDir: string) {
  const def = protoLoader.loadSync(join(repo, "proto/api.proto"), { includeDirs: [join(repo, "crates/discovery-node/proto")], keepCase: true });
  const api = grpc.loadPackageDefinition(def) as any;
  const client = new api.makers.api.v1.Node(`unix:${resolve(dataDir)}/node.sock`, grpc.credentials.createInsecure());
  const auth = new grpc.Metadata();
  const cookie = readCookie(dataDir);
  if (cookie) auth.set("authorization", cookie);
  return { client, auth };
}

function publish(client: any, auth: grpc.Metadata, envelope: Uint8Array, what: string): Promise<void> {
  return new Promise((done) =>
    client.PublishSigned({ envelope: Buffer.from(envelope) }, auth, (err: grpc.ServiceError | null) => {
      // FAILED_PRECONDITION: no peer on the makers topic yet. INVALID_ARGUMENT: the message was refused.
      console.log(err ? `publish ${what} failed: ${grpc.status[err.code]}: ${err.details}` : `published ${what}`);
      done();
    }),
  );
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-market-discovery") },
    "secret-hex": { type: "string" },
    "swap-endpoint": { type: "string" },
    "swap-type": { type: "string", multiple: true }, // satkas swap type: kas2btc, btc2kas, kas2sat, sat2kas
  },
});
if (!args["swap-endpoint"]) throw new Error("--swap-endpoint is required");
const secret = args["secret-hex"] ? Buffer.from(args["secret-hex"], "hex") : randomBytes(32);
const swapTypes = [...new Set(args["swap-type"] ?? ["kas2btc", "btc2kas"])];
const unknown = swapTypes.filter((t) => !(t in SWAP_TYPE_DIRECTION));
if (unknown.length > 0) {
  console.error(`unknown swap type ${unknown.join(", ")}; known: ${Object.keys(SWAP_TYPE_DIRECTION).join(", ")}`);
  process.exit(2);
}
const directions = swapTypes.map((t) => SWAP_TYPE_DIRECTION[t]);
console.log(`maker ${Buffer.from(schnorr.getPublicKey(secret)).toString("hex").slice(0, 12)}… serving ${directions.map(([f, t]) => `${f}->${t}`).join(", ")}`);
const { client, auth } = connect(args["data-dir"]!);

// Re-announce every REFRESH_MS, and at once whenever the directions or the endpoint change.
const announce = () => publish(client, auth, signedOnline(secret, args["swap-endpoint"]!, directions), "online");
await announce();
const timer = setInterval(announce, REFRESH_MS);
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    clearInterval(timer);
    await publish(client, auth, signedOffline(secret), "offline");
    client.close();
  });
}
