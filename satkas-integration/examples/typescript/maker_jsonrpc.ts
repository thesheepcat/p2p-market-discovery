// satkas maker over the p2p-offers JSON-RPC API (WebSocket).
//
// Publishes the maker's book every 60 seconds and withdraws it (signed Cancel) on Ctrl+C.
// The daemon needs `[jsonrpc] enabled = true`.
//
// Setup (in this folder):  npm install
// Run (Node.js 22.18 or later runs TypeScript directly):
//   node maker_jsonrpc.ts --data-dir ~/.p2p-offers --secret-hex <satkas node key> --swap-endpoint <swap server>

import { createHash, randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { schnorr } from "@noble/curves/secp256k1.js";
import protobuf from "protobufjs";
import WebSocket from "ws";

const MARKET = "KAS-BTC";
const TTL_MS = 180_000; // the node refuses books that live longer than 3 minutes
const REFRESH_MS = 60_000;
const BOOK_DOMAIN = Buffer.from("p2p-offers/v1/book\0");
const CANCEL_DOMAIN = Buffer.from("p2p-offers/v1/cancel\0");

const offerProto = fileURLToPath(new URL("../../../crates/offer-node/proto/offer.proto", import.meta.url));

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

// ---- JSON-RPC -----------------------------------------------------------------------------------

/** Minimal JSON-RPC 2.0 client over one WebSocket. */
class JsonRpc {
  private nextId = 1;
  private pending = new Map<number, { ok: (v: any) => void; fail: (e: Error) => void }>();
  private ws: WebSocket;

  constructor(ws: WebSocket) {
    this.ws = ws;
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw.toString());
      const waiter = this.pending.get(msg.id);
      if (!waiter) return;
      this.pending.delete(msg.id);
      // Error codes: -32602 invalid input, 1001 no peer on the market, 1002 shutting down, 1003 internal.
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

async function publish(rpc: JsonRpc, envelope: Uint8Array) {
  try {
    await rpc.call("publishSigned", { envelope_hex: Buffer.from(envelope).toString("hex") });
    console.log("published");
  } catch (e) {
    console.log(`publish failed: ${(e as Error).message}`);
  }
}

const { values: args } = parseArgs({
  options: {
    "data-dir": { type: "string", default: join(homedir(), ".p2p-offers") },
    url: { type: "string", default: "ws://127.0.0.1:9470" },
    "secret-hex": { type: "string" },
    "swap-endpoint": { type: "string" },
  },
});
if (!args["swap-endpoint"]) throw new Error("--swap-endpoint is required");
const secret = args["secret-hex"] ? Buffer.from(args["secret-hex"], "hex") : randomBytes(32);
const cookie = readFileSync(join(args["data-dir"]!, ".cookie"), "utf8").trim();
const rpc = await JsonRpc.open(args.url!, cookie);

const refresh = () => publish(rpc, signedBook(secret, args["swap-endpoint"]!, currentLadders()));
await refresh();
const timer = setInterval(refresh, REFRESH_MS); // also publish at once whenever prices change
process.once("SIGINT", async () => {
  clearInterval(timer);
  await publish(rpc, signedCancel(secret));
  rpc.close();
});
