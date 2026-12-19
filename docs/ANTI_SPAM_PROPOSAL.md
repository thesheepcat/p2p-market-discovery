# Anti-spam and fake-maker protection: fidelity bonds and proof of work

*Proposal, 2026-12-18. Not implemented yet: see "To be implemented" in the [README](../README.md).*

Two mechanisms can make a maker identity costly on the p2p-market-discovery network: a fidelity bond in locked KAS, and a proof of work per maker key. They are independent and complementary: the bond is the stronger of the two and yields a trust index; proof of work is a cheaper filter that needs no chain access.

## Overview

- **Fidelity bond:** the maker locks KAS on the Kaspa chain for a chosen period, in an output that only its own maker key can spend once the lock ends. It attaches a proof of that output to its announcements. Nodes that enable bond filtering, and takers' apps, verify the bond on chain and give the maker a trust index that grows with the amount locked and, less steeply, with the total lock duration.
- **Proof of work:** before nodes accept a maker key, the maker must solve a RandomX puzzle bound to that key, costing a few minutes of CPU. Nodes verify it with a single hash of a few milliseconds, so creating many keys becomes expensive without any capital or chain access.

## The problem today

Maker keys cost nothing to create, so the network cannot tell one honest maker from thousands of fake ones.

- **Spam:** each key is rate-limited (a burst of 3 messages, then 1 every 10 s), but an attacker simply uses many keys. Each node stores at most `max_makers` makers, so a flood can also evict honest makers from nodes' lists.
- **Fake makers:** a signature only proves ownership of a key. Nothing proves the maker has liquidity, a working `swap_endpoint`, or any history. A fake maker can quote prices it never honours, and reputation fails because a new key resets it.

The protocol already reserves the hooks: the `trust_proofs` field of `MakerOnline` (`TrustProof { scheme, data }`) and the `[anti_spam]` configuration section, where only `kind = "none"` is accepted today. This proposal replaces `kind` with two independent switches, `bond_filter` and `require_pow`, both off by default.

## Solution 1: fidelity bond

A bond is a Kaspa UTXO locked until a chosen time and spendable afterwards only by the maker key, so the network can check both the capital and its commitment on chain.

**Bond output.** The maker sends A KAS to a P2SH address whose redeem script is:

```
<lock_time> OP_CHECKLOCKTIMEVERIFY OP_DROP <maker_pubkey> OP_CHECKSIG
```

- `maker_pubkey` is the 32-byte x-only secp256k1 key the maker announces with (for satkas, the node key). Kaspa signs with the same BIP340 Schnorr scheme, so one key serves both.
- `lock_time` is a DAA score (or a millisecond timestamp) after which the output can be spent. Before it, nobody can move the funds, not even the maker.
- Because the script contains the maker key, a bond cannot be reused by another maker key.

**Proof in the announcement.** The maker adds one entry to `trust_proofs`: `scheme = "kaspa-bond/v1"`, `data` = the outpoint (transaction id and index), the amount in sompi, `lock_time` and the redeem script. The announcement's own signature by the maker key binds the proof to the maker.

**Verification** (by filtering nodes and by takers' apps with the bond check on):

1. Check that the redeem script has the exact form above and that its key equals the announcement's `maker_pubkey`.
2. Derive the P2SH address and ask a Kaspa node (`GetUtxosByAddresses`, which needs the node's UTXO index) whether that outpoint exists, unspent, with the stated amount.
3. Check the minimums (see "Accepted values" below): at least 1,000 KAS, and a total lock of at least 1 day. The total lock runs from the UTXO's confirmation (its block DAA score, returned by the same RPC call) to `lock_time`. Also require a minimum UTXO age, for example 10 minutes.
4. Cache the result per maker key until `lock_time`: a time-locked output cannot be spent earlier, so one check holds until unlock. During the renewal grace (below), re-check that the funds are still unspent or have moved into a new bond of the same maker key.

**Configuration:** `[anti_spam] bond_filter = true`, with the Kaspa node's RPC address. Filtering is optional: see "Where bonds are checked" below.

**To confirm against rusty-kaspa before building:** the exact opcode name and lock-time semantics (DAA score or timestamp threshold), the P2SH address derivation, and how to turn the UTXO's confirmation DAA score and `lock_time` into days.

## Trust index

The trust index TI is a score from 0 to 100 computed from the amount locked and the total lock duration. The amount weighs more than the time, and one large bond beats many small ones.

**Step 1, bond value E.** A = amount locked in KAS; T = total lock duration in days, from the bond's confirmation to `lock_time`, capped at 730 days:

```math
E = A \cdot \sqrt{\frac{\min(T,\; 730)}{365}}
```

**Step 2, trust index.** E_ref is a network constant, proposed at 50,000: the bond value that scores exactly 50. With KAS at about $0.022 (December 2026), about 100,000 KAS (about $2,200) locked for 90 days scores 50.

```math
TI = 100 \cdot \frac{E^2}{E^2 + E_{ref}^2}
```

**When a bond counts:** while its funds are locked, at full value until the day it unlocks, and then during a renewal grace of 7 days or the bond's own lock duration, whichever is shorter, provided the funds stay unspent or move directly into a new bond of the same maker key. After that, or once the funds move anywhere else, the bond scores 0.

**Carried-over history (optional):** when a bond's funds move into a new bond of the same maker key within the grace, the new bond's total lock duration includes the old one's, still capped at 730 days. A maker that renews continuously keeps its full time weight instead of restarting at each bond.

### Accepted values

| Parameter | Minimum to count | Maximum accepted | Maximum that counts |
| --- | --- | --- | --- |
| Amount | 1,000 KAS | No limit | No limit; TI saturates near 100, ranking by E² keeps growing |
| Total lock duration | 1 day | No limit | 730 days: longer locks score as 2 years |

The smallest qualifying bond, 1,000 KAS for 1 day, scores E ≈ 52 and TI ≈ 0.00011. Makers' clients that create bonds should warn against locks beyond 730 days: they keep the funds out of reach longer and add nothing to the score.

There is deliberately no cap on the amount: a capped holder would split its capital into several identities at the cap, which is exactly what the squared weighting discourages.

### Same score, different balances

At any score, a 7-day bond needs about 10.2 times the amount of a 2-year bond (√(730 / 7) ≈ 10.2), and a 90-day bond about 2.8 times.

**TI 25** (E ≈ 28,868):

| Amount locked | Total lock | KAS × days committed | TI |
| --- | --- | --- | --- |
| 208,450 KAS | 7 days | 1,459,150 | 25.0 |
| 58,130 KAS | 90 days | 5,231,700 | 25.0 |
| 20,410 KAS | 730 days | 14,899,300 | 25.0 |

**TI 50** (E = 50,000):

| Amount locked | Total lock | KAS × days committed | TI |
| --- | --- | --- | --- |
| 361,050 KAS | 7 days | 2,527,350 | 50.0 |
| 100,690 KAS | 90 days | 9,062,100 | 50.0 |
| 35,360 KAS | 730 days | 25,812,800 | 50.0 |

**TI 90** (E = 150,000):

| Amount locked | Total lock | KAS × days committed | TI |
| --- | --- | --- | --- |
| 1,083,150 KAS | 7 days | 7,582,050 | 90.0 |
| 302,080 KAS | 90 days | 27,187,200 | 90.0 |
| 106,070 KAS | 730 days | 77,431,100 | 90.0 |

### Trust index by amount and duration

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="trust-index-dark.svg">
  <img src="trust-index-light.svg" alt="Trust index (0 to 100) against amount locked, from 1,000 to 10,000,000 KAS on a log scale, for locks of 1, 7, 90 and 730 days. Each curve is the same S-shape shifted left as the lock gets longer; TI 50 is reached at about 35,360 KAS for 730 days, 100,690 for 90 days, 361,050 for 7 days and 955,000 for 1 day.">
</picture>

To try other amounts and durations, open the [trust index calculator](ti-calculator.html). GitHub shows an HTML file as source code, so the calculator runs only when the docs are served by GitHub Pages or when the file is opened locally in a browser.

The same curve, shifted: a longer lock moves it left, so less KAS reaches the same score. Beyond 730 days it stops moving. Values behind the chart:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="trust-index-heatmap-dark.svg">
  <img src="trust-index-heatmap-light.svg" alt="Heatmap of the trust index for amounts of 10,000, 50,000, 100,000, 250,000, 500,000 and 1,000,000 KAS (rows) locked for 1, 7, 90, 365 and 730 days (columns), red for low, gray at 50, green for high. 10,000 KAS: below 0.1, below 0.1, 1.0, 3.8, 7.4. 50,000 KAS: 0.3, 1.9, 19.8, 50.0, 66.7. 100,000 KAS: 1.1, 7.1, 49.7, 80.0, 88.9. 250,000 KAS: 6.4, 32.4, 86.0, 96.2, 98.0. 500,000 KAS: 21.5, 65.7, 96.1, 99.0, 99.5. 1,000,000 KAS: 52.3, 88.5, 99.0, 99.8, 99.9.">
</picture>

**Why this shape:**

- **Total duration, not time left:** there is no slashing, so the deterrent is the cost of building the identity. Days already locked are cost really paid: a bond with 2 days left scores as much as on its first day.
- **Counts only while locked:** once the funds can move, the same capital could back another identity, so an unlocked bond stops counting after the renewal grace.
- **The amount leads:** Sybil resistance comes from capital, and a long lock on a small amount costs almost nothing. Doubling the amount doubles E; doubling the lock raises it by about 41%, up to 730 days.
- **Squared, so splitting does not pay:** filtering nodes evict by E², and TI orders makers the same way. One 100,000 KAS bond weighs 10 times more than ten 10,000 KAS bonds together.
- **Saturating:** TI approaches 100 without reaching it, so the displayed score stays readable while E² still orders the largest bonds.

**How it is used:** filtering nodes evict by E² when their list is full, and takers' apps rank makers by TI. See "Where bonds are checked" below.

## Where bonds are checked

Bonds are checked in two places, each optional: in discovery nodes, by each node's operator, and in takers' apps, by each user. Both apply the same rule: a maker counts only if its bond meets the minimums in "Accepted values" and is still locked or within its renewal grace. Makers' clients create and renew their bonds and put the bond data in their announcements; the announcer does not create bonds, it publishes the bond data set in its configuration.

### Node filtering

- **One setting,** `bond_filter = true | false`, off by default. Operators cannot set other thresholds.
- **One rule everywhere:** a filtering node applies the rule to its own maker list, to the announcements it forwards and to what its API returns. A maker that fails it is never stored or forwarded.
- **Eviction:** when its list reaches `max_makers`, a filtering node evicts the maker with the lowest E² first, so a flood of cheap keys cannot push out bonded makers.
- **No penalties:** makers without a valid bond received from peers are dropped silently (GossipSub `Ignore`, never `Reject`), so unfiltered peers are not penalized for forwarding them and the mesh does not split.
- **Kaspa access:** a filtering node queries a Kaspa node with the UTXO index, local or remote. A remote Kaspa node is reached directly over clearnet, in Tor mode too: its operator sees the node's IP and the bond addresses it queries.
- **Without a Kaspa node,** an operator runs the node unfiltered: it stores and forwards every maker, as today. Spam is stopped by filtering nodes but still flows among unfiltered ones; proof of work (Solution 2) is the complementary measure that would protect those too.

### Taker's side filtering

- **Bond check:** on by default and set by each user, it applies the same rule to the makers received from the node. Behind a filtering node it repeats a check already made; behind an unfiltered node it does all the work itself, which takes longer. The node's API says nothing about whether it filtered.
- **Kaspa access:** the app uses the local Kaspa node it already needs for swaps.
- **Ranking:** the app ranks makers by TI. It may hide more makers for display, depending on its implementation.
- **Seeing every maker:** an unfiltered node with the app's check off shows every maker, unbonded ones included.
- **Maker identity at the endpoint:** the announcement's signature ties the bond and the endpoint to the maker key, but nothing proves that the server at the endpoint holds that key. A bonded maker X could announce the onion of an unbonded maker V: takers would see X's trust index and trade with V. This is bond renting. The app closes it with one check, described below.

**The fix, on the taker side only:** satkas makers already sign every direct API response (price, quote, init_swap) with their node key, which is also their announcement and bond key, and satkas takers verify that signature. Today the taker checks it against the `pubkey` carried by the response itself, and pins whatever key an endpoint answers with first. Instead, when contacting a maker found through discovery, the taker must reject any response whose `pubkey` differs from the announced `maker_pubkey` for that endpoint. In satkas, `discovery_taker_node` already keeps each maker's endpoint under its announced pubkey, so the change is a few lines in `_check_and_pin_maker` or `ping_maker`. Makers, discovery nodes and the network are unchanged.

- **No nonce needed:** price responses carry `valid_until`, so a replayed quote soon expires; init_swap responses are built for one swap request and cannot be replayed into another.
- **Effect on renting:** V could then answer only by holding X's private key, which can spend X's bond once the lock ends. Renting a trust index means handing over the bond.
- **Requirement:** every taker's client must apply this check, otherwise the trust index can be rented.

## Fidelity bond: pros, cons, issues solved

**Issues solved:**

- **Spam:** every identity that counts costs locked capital. Filtering nodes never store or forward unbonded keys, and evict the lowest-ranked makers first, so floods cannot crowd out bonded makers there. Unfiltered nodes stay exposed.
- **Fake makers:** a fake maker must tie up real KAS for each identity, and more of it the shorter the lock; its trust index tells takers how much it has committed. Its identity also becomes long-lived, so taker reputation finally sticks to it. This holds only if takers' clients check that the endpoint answers with the announced key (see "Taker's side filtering").

**Pros:**

- Strongest Sybil resistance of the options: the cost is real capital, not electricity or CPU time.
- A graded trust index on top of the yes/no minimum: filtering nodes use it to choose which makers to evict, takers' apps to rank makers.
- Funds are never lost: the maker gets them back at unlock, paying only the opportunity cost.
- Verified once per bond: a time-locked output cannot move before `lock_time`.

**Cons:**

- **Kaspa node needed for filtering:** a filtering node needs RPC access to a Kaspa node with the UTXO index, local or remote. Nodes without one run unfiltered, so spam keeps flowing among them.
- **Privacy:** the bond links the maker key to an on-chain output, and to wherever its funds came from. Funding it from a fresh, clean output reduces this but does not remove it.
- **Favours capital:** new or small makers rank below wealthy ones. E_ref must stay low enough for small honest makers to reach a meaningful score.
- **Short-term capital:** with a 1-day minimum, someone who can borrow or briefly gather a large amount scores high for a day: 2.87 million KAS for 1 day reaches TI ≈ 90. If short-term KAS lending becomes common, raise the minimum lock or weight time more.
- **No slashing:** a misbehaving maker loses nothing beyond the opportunity cost. The bond deters fake makers but cannot punish fake offers.
- **New code:** the bond scheme, Kaspa RPC client and cache in the node; bond creation and renewal in makers' clients; bond data in the announcer's configuration; the bond check, TI ranking and endpoint key check in takers' apps.

## Solution 2: proof of work

Each maker key carries a RandomX proof of work, renewed every 30 days, that takes a desktop CPU a few minutes to find and a node one hash, roughly 10 to 20 ms, to check.

**Algorithm: RandomX**, Monero's proof of work since 2019. It executes random programs that exercise the CPU's caches, branch prediction and floating-point units, so GPUs and ASICs gain little over an ordinary CPU. Kaspa's ASIC-mined kHeavyHash is ruled out for that reason. The reference implementation is C++ (tevador/RandomX) with Rust bindings (`randomx-rs`); satkas (Python) and the TypeScript examples need bindings or a WebAssembly build.

**Two modes, both derived from a key K:**

- **Fast mode** (makers, to solve): a 2 GiB dataset, built in a few seconds, then about 1,000 hashes per second per modern x86 core.
- **Light mode** (nodes, to verify): a 256 MiB cache, built in under a second, then one hash in roughly 10 to 20 ms.

**Puzzle.** The maker searches for a `nonce` such that the hash starts with at least `d` zero bits:

```
K = "makers-online/v1/pow\0" || epoch
h = RandomX(K, maker_pubkey || nonce)      (32-byte output)
```

- `epoch` = Unix time divided by 30 days. K changes once per epoch, so precomputed datasets and hardware tuned to one dataset go stale every month.
- A proof is valid during its epoch and the first 3 days of the next one. Makers can compute the next epoch's proof ahead of time, since the epoch number is known in advance.
- `d` = 17 bits is a proposed network constant: about 131,000 hashes on average, roughly 2 to 4 minutes on one modern x86 core. ARM boards such as a Raspberry Pi are several times slower. All timings are estimates to measure.

**Proof in the announcement:** one `trust_proofs` entry, `scheme = "pow-randomx/v1"`, `data` = `epoch` (4 bytes) and `nonce` (8 bytes). The announcement's signature binds it to the maker key.

**Verification by a node:**

1. Run the cheap checks first (size, signature, rate limit), then one light-mode hash.
2. Cache the result per maker key and epoch. Each key costs one verification per epoch, not one per announcement.
3. Limit verifications of unknown keys per peer and per second, and remember keys that failed, so bogus proofs cannot become a denial-of-service lever.
4. Keep the current epoch's 256 MiB cache, plus the previous one during the 3-day grace period (512 MiB at most).

**Configuration:** `[anti_spam] require_pow = true`, optional per node like the bond filter. The algorithm, epoch and difficulty are network constants, not node settings. No Kaspa node and no capital are needed, but each node needs 256 to 512 MiB of RAM for the cache.

## Proof of work: pros, cons, issues solved

**Issues solved:**

- **Spam:** each maker key costs about 3 CPU-minutes every 30 days. A thousand fake keys then cost about 50 CPU-hours a month instead of nothing, and nodes that require proof of work drop keys without a valid proof before storing them.
- **Fake makers (partly):** fake identities become costly to create in bulk, but one patient attacker can still afford a handful. Proof of work says nothing about capital or honesty, and gives no trust ranking.

**Pros:**

- No Kaspa node, no capital and no on-chain trace: privacy is untouched, and small honest makers are not disadvantaged by wealth.
- Self-contained: the RandomX library, one `trust_proofs` scheme, a cache. Every node can verify it on its own.
- Cheap for one honest maker: a few minutes of CPU a month, run in the background. RandomX has secured Monero since 2019, and no GPU or ASIC beats an ordinary CPU at it by much.

**Cons:**

- **Weak against resourced attackers:** rented cloud CPUs make thousands of keys affordable for a determined attacker, at well under a dollar per hundred keys.
- **A blunt dial:** a difficulty high enough to stop attackers is painful on a Raspberry Pi; one low enough for the Pi barely slows attackers down. RandomX widens the gap: it is tuned for x86 desktop and server CPUs, and makers need 2 GiB of RAM for fast mode.
- **Verification cost:** a 256 MiB cache per node and roughly 10 to 20 ms per new key, far heavier than a signature check, so it needs the rate limits above to avoid becoming a denial-of-service lever.
- **Binary:** a key passes or fails. It cannot rank makers, evict the least trusted first, or tell takers how much a maker has at stake.

## Comparison and recommendation

The two solutions are independent and complementary: the fidelity bond is the main protection and gives the trust index; proof of work can be added on its own.

|  | Fidelity bond | Proof of work |
| --- | --- | --- |
| Cost of one identity | Locked KAS (opportunity cost) | About 3 CPU-minutes per 30 days |
| Stops spam | On filtering nodes | Against small attackers, on nodes that require it |
| Deters fake makers | Yes, with capital at stake | Only in bulk |
| Ranks makers | Yes, trust index 0–100 | No, pass or fail |
| Node requirements | Filtering nodes only: a Kaspa node with UTXO index, local or remote | 256–512 MiB of RAM for the RandomX cache |
| Privacy impact | Links maker key to an on-chain output | None |
| Verification | One RPC query per bond, cached until unlock | One RandomX hash (10–20 ms) per key per epoch |

**Proposed rollout:**

1. **Fidelity bond:** bond creation in makers' clients, bond data in announcements and in the announcer's configuration, optional bond filtering in nodes, and the bond check, TI ranking and endpoint key check in takers' apps.
2. **Proof of work, if needed:** a complementary measure, mainly to protect unfiltered nodes from floods.
3. **Taker reputation on top:** once identities cost something, each taker's record of completed and failed swaps per maker key becomes meaningful.

**Open questions:** the values of E_ref and of the PoW difficulty, set with KAS's market price in mind; whether to adopt the carried-over history; how makers' clients create and renew bonds; and the Kaspa script details flagged above.
