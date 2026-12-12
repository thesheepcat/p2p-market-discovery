// satkas maker over the p2p-offers gRPC API (Unix socket).
//
// Publishes the maker's book every 60 seconds and withdraws it (signed Cancel) on Ctrl+C.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly):
//   node maker_grpc.ts --data-dir ~/.p2p-offers --secret-hex <satkas node key> --swap-endpoint <swap server>

import { createHash, randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { schnorr } from "@noble/curves/secp256k1.js";
import protobuf from "protobufjs";

const MARKET = "KAS-BTC";
const TTL_MS = 180_000; // the node refuses books that live longer than 3 minutes
const REFRESH_MS = 60_000;
const BOOK_DOMAIN = Buffer.from("p2p-offers/v1/book\0");
const CANCEL_DOMAIN = Buffer.from("p2p-offers/v1/cancel\0");

const repo = fileURLToPath(new URL("../../../", import.meta.url));
const apiProto = join(repo, "proto/api.proto");
const offerProto = join(repo, "crates/offer-node/proto/offer.proto");

// ---- signing ------------------------------------------------------------------------------------

const offers = protobuf.loadSync(offerProto); // field names become camelCase
const MakerBook = offers.lookupType("offers.v1.MakerBook");
const Cancel = offers.lookupType("offers.v1.Cancel");
const Envelope = offers.lookupType("offers.v1.Envelope");

type Level = { price: number; minAmount: number; maxAmount: number };
type Ladders = Record<string, Level[]>; // satkas shape: { sat2kas: [...], kas2sat: [...] }

/** BIP340 Schnorr signature over SHA-256(domain || body), with the satkas node key. */
function sign(secret: Uint8Array, domain: Buffer, body: Uint8Array): Uint8Array {
  const digest = createHash("sha256").update(domain).update(body).digest();
  return schnorr.sign(digest, secret);
}

/** A signed Envelope with the maker's whole book. */
function signedBook(secret: Uint8Array, swapEndpoint: string, ladders: Ladders): Uint8Array {
  const now = Date.now();
  const body = MakerBook.encode(
    MakerBook.fromObject({
      version: 1,
      keyType: "SECP256K1_SCHNORR",
      makerPubkey: schnorr.getPublicKey(secret), // 32-byte x-only key
      market: MARKET,
      createdAtMs: now,
      expiresAtMs: now + TTL_MS,
      sequence: now, // strictly increasing: the creation time in ms
      swapEndpoint,
      sides: Object.entries(ladders).map(([swapType, levels]) => ({ swapType, levels })),
    }),
  ).finish();
  return Envelope.encode({ book: { body, signature: sign(secret, BOOK_DOMAIN, body) } }).finish();
}

/** A signed Envelope withdrawing the maker's book (the satkas `server_goodbye`). */
function signedCancel(secret: Uint8Array): Uint8Array {
  const now = Date.now();
  const body = Cancel.encode(
    Cancel.fromObject({
      version: 1,
      keyType: "SECP256K1_SCHNORR",
      makerPubkey: schnorr.getPublicKey(secret),
      market: MARKET,
      createdAtMs: now,
      sequence: now, // greater than the last book's sequence
    }),
  ).finish();
  return Envelope.encode({ cancel: { body, signature: sign(secret, CANCEL_DOMAIN, body) } }).finish();
}

// ---- satkas side (replace with the real maker state) ---------------------------------------------

function currentLadders(): Ladders {
  return {
    sat2kas: [{ price: 101, minAmount: 10_000, maxAmount: 500_000 }],
    kas2sat: [{ price: 99, minAmount: 10_000, maxAmount: 500_000 }],
  };
}

// ---- gRPC ---------------------------------------------------------------------------------------

function connect(dataDir: string) {
  const def = protoLoader.loadSync(apiProto, { includeDirs: [join(repo, "crates/offer-node/proto")], keepCase: true });
  const api = grpc.loadPackageDefinition(def) as any;
  const client = new api.offers.api.v1.OfferNode(`unix:${resolve(dataDir)}/node.sock`, grpc.credentials.createInsecure());
  const auth = new grpc.Metadata();
  auth.set("authorization", readFileSync(join(dataDir, ".cookie"), "utf8").trim());
  return { client, auth };
}

function publish(client: any, auth: grpc.Metadata, envelope: Uint8Array): Promise<void> {
  return new Promise((done) =>
    client.PublishSigned({ envelope: Buffer.from(envelope) }, auth, (err: grpc.ServiceError | null) => {
      // FAILED_PRECONDITION: no peer subscribed to the market yet. INVALID_ARGUMENT: the message was refused.
      console.log(err ? `publish failed: ${grpc.status[err.code]}: ${err.details}` : "published");
      done();
    }),
  );
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-offers") },
    "secret-hex": { type: "string" },
    "swap-endpoint": { type: "string" },
  },
});
if (!args["swap-endpoint"]) throw new Error("--swap-endpoint is required");
const secret = args["secret-hex"] ? Buffer.from(args["secret-hex"], "hex") : randomBytes(32);
const { client, auth } = connect(args["data-dir"]!);

const refresh = () => publish(client, auth, signedBook(secret, args["swap-endpoint"]!, currentLadders()));
await refresh();
const timer = setInterval(refresh, REFRESH_MS); // also publish at once whenever prices change
process.once("SIGINT", async () => {
  clearInterval(timer);
  await publish(client, auth, signedCancel(secret));
  client.close();
});
