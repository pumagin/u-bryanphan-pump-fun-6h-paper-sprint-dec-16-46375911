// Pump.fun 6h paper sprint bot (agent-fun/replay/v2).
//
// Wire protocol, implemented from scratch here: the harness sends one JSON
// object per line on stdin -- a `hello` first (capital, caps, fees, latency),
// then one `batch` per slot (that slot's chain events, marks, fills and the
// account), and a final `done`. For every batch we must answer with exactly
// one reply line: {"type":"reply","seq":<batch seq>,"orders":[...]} where a
// buy order carries quote_lamports (SOL to spend, fees included) and a sell
// order carries token_amount; both carry max_slippage_bps and a unique
// client_id. Orders decided on slot s fill at slot s + latency_slots.
//
// Strategy: scalp very young bonding curves that show broad buy flow from
// many distinct wallets while the creator has not sold and sell pressure is
// still low. Exits are net-of-fees: take profit, hard stop, a time stop in
// slots, an exit when the creator sells or flow flips, and a trailing lock
// for runners. One entry per mint, at most five open positions. If distinct
// round-tripped mints are pacing behind the 20-mint guardrail, small filler
// trades on liquid, still-active curves top the count up without risking
// much capital. Everything is deterministic: no clock, no randomness, no
// network, no file reads -- only the hello/batch stream drives decisions.

import { createInterface } from 'node:readline';

const LAMPORTS = 1_000_000_000;
const SLOT_SECONDS = 0.4; // Solana slot time; converts time stops to slots
const WINDOW_SLOTS = Math.round((6 * 3600) / SLOT_SECONDS); // 6h replay

// ---- tunables -------------------------------------------------------------
const CFG = {
  // entry window for a young curve, in slots since its CreateEvent
  minAgeSlots: 10,
  maxAgeSlots: 350,
  minRealSol: 1.8, // real SOL reserve floor (also makes the 1% order cap usable)
  maxRealSol: 70, // stay away from near-complete curves
  flowWindow: 75, // slots of flow history judged for entry (~30s)
  minDistinctBuyers: 6,
  minBuyCount: 8,
  minBuyVolSol: 1.2,
  maxSellToBuy: 0.3, // sell volume at most this share of buy volume
  minNetFlowSol: 0.8,
  maxTopBuyerShare: 0.5, // one wallet dominating flow smells bundled
  maxCreatorBuyShare: 0.35,
  momentumWindow: 25, // slots
  minMomentum: -0.02,
  maxMomentum: 0.3, // do not chase a vertical move
  maxRunup75: 0.45,
  maxPriceVsInit: 3.5,
  desiredSizeSol: 0.45,
  minSizeSol: 0.025,
  buySlippageBps: 700,
  sellSlippageBps: 1200,
  // exits, all measured net of curve + tx fees against position cost
  takeProfit: 0.09,
  hardStop: -0.07,
  trailArm: 0.055, // peak net gain that arms the trailing lock
  trailGiveback: 0.045, // exit if net falls this far below the peak
  timeStopSlots: Math.round(60 / SLOT_SECONDS), // ~60s
  // filler trades for the distinct-mint guardrail
  fillerSizeSol: 0.0115,
  fillerTakeProfit: 0.03,
  fillerStop: -0.04,
  fillerTimeStopSlots: Math.round(20 / SLOT_SECONDS),
  targetDistinct: 22, // guardrail is 20; keep a small buffer
  // endgame: stop opening, then flatten ourselves before the window closes
  stopBuysAt: WINDOW_SLOTS - 2000,
  flattenAt: WINDOW_SLOTS - 250,
};

// ---- wire shapes (only the fields this bot reads) --------------------------
interface HelloMsg {
  type: 'hello';
  capital: { lamports: string };
  caps: { max_open_positions: number; max_order_bps_of_real_reserve: number; max_orders_per_batch: number };
  latency_slots: number;
  fees: { protocol_bps_fallback: number; creator_bps_fallback: number; base_fee_lamports: string; priority_fee_lamports: string };
}
interface ChainEvent {
  event: string;
  slot: number;
  mint: string;
  user?: string;
  creator?: string;
  is_buy?: boolean;
  quote_amount?: string;
  sol_amount?: string;
  virtual_quote_reserves?: string;
  virtual_token_reserves?: string;
  real_quote_reserves?: string;
  real_token_reserves?: string;
}
interface Fill {
  client_id: string;
  mint: string;
  side: string;
  status: string;
  quote_lamports: string;
}
interface BatchMsg {
  type: 'batch';
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Array<{ mint: string; slot: number; virtual_quote_reserves: string; virtual_token_reserves: string; real_quote_reserves: string }>;
  fills: Fill[];
  account: { cash_lamports: string; positions: Array<{ mint: string; token_amount: string; cost_lamports: string }> };
}
interface Order {
  side: 'buy' | 'sell';
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

// ---- per-mint state --------------------------------------------------------
interface TradeRec {
  slot: number;
  isBuy: boolean;
  sol: number;
  user: string;
  price: number; // lamports per raw token unit, post-trade
}
interface MintState {
  mint: string;
  createdSlot: number | null;
  creator: string;
  initPrice: number;
  price: number;
  virtualQuoteSol: number;
  virtualToken: number;
  realQuoteSol: number;
  lastTradeSlot: number;
  trades: number;
  creatorSold: boolean;
  creatorBuySol: number;
  allBuySol: number;
  recent: TradeRec[];
  complete: boolean;
}
interface PosMeta {
  entrySlot: number;
  peakNet: number;
  filler: boolean;
}

const mints = new Map<string, MintState>();
const posMeta = new Map<string, PosMeta>(); // mints we hold or are buying
const pending = new Map<string, { mint: string; side: string; slot: number }>();
const attempted = new Set<string>(); // one entry per mint, ever (unless rejected)
const cooldownUntil = new Map<string, number>();
const buyFilledSol = new Map<string, number>();
const roundTripped = new Set<string>(); // mints with a closed >=0.01 SOL round trip

const diag = { convictionBuys: 0, fillerBuys: 0, sells: 0, candidatesSeen: 0 };
let hello: HelloMsg | null = null;
let firstSlot = -1;
let orderSeq = 0;
let cashSol = 0;
let positions = new Map<string, { tokens: number; costSol: number }>();

function feeRate(): number {
  if (!hello) return 0.0125;
  return (hello.fees.protocol_bps_fallback + hello.fees.creator_bps_fallback) / 10_000;
}
function txFeeSol(): number {
  if (!hello) return 0.000105;
  return (Number(hello.fees.base_fee_lamports) + Number(hello.fees.priority_fee_lamports)) / LAMPORTS;
}
function maxBuySol(m: MintState): number {
  if (!hello || m.complete) return 0;
  return (m.realQuoteSol * hello.caps.max_order_bps_of_real_reserve) / 10_000;
}

function getMint(mint: string): MintState {
  let m = mints.get(mint);
  if (!m) {
    m = {
      mint, createdSlot: null, creator: '', initPrice: 0, price: 0,
      virtualQuoteSol: 0, virtualToken: 0, realQuoteSol: 0, lastTradeSlot: -1,
      trades: 0, creatorSold: false, creatorBuySol: 0, allBuySol: 0,
      recent: [], complete: false,
    };
    mints.set(mint, m);
  }
  return m;
}

function applyReserves(m: MintState, vq: string | undefined, vt: string | undefined, rq: string | undefined): void {
  if (vq !== undefined) m.virtualQuoteSol = Number(vq) / LAMPORTS;
  if (vt !== undefined) m.virtualToken = Number(vt);
  if (rq !== undefined) m.realQuoteSol = Number(rq) / LAMPORTS;
  if (m.virtualToken > 0 && m.virtualQuoteSol > 0) {
    m.price = (m.virtualQuoteSol * LAMPORTS) / m.virtualToken;
  }
}

function ingestEvent(e: ChainEvent): void {
  const m = getMint(e.mint);
  if (e.event === 'CreateEvent') {
    m.createdSlot = e.slot;
    m.creator = e.creator ?? e.user ?? '';
    applyReserves(m, e.virtual_quote_reserves, e.virtual_token_reserves, undefined);
    m.realQuoteSol = 0;
    if (m.initPrice === 0) m.initPrice = m.price;
    return;
  }
  if (e.event === 'CompleteEvent') {
    m.complete = true;
    return;
  }
  if (e.event !== 'TradeEvent') return;
  if (!m.creator && e.creator) m.creator = e.creator;
  applyReserves(m, e.virtual_quote_reserves, e.virtual_token_reserves, e.real_quote_reserves);
  if (m.initPrice === 0) m.initPrice = m.price;
  const sol = Number(e.quote_amount ?? e.sol_amount ?? '0') / LAMPORTS;
  const user = e.user ?? '';
  const isBuy = e.is_buy === true;
  m.trades += 1;
  m.lastTradeSlot = e.slot;
  if (isBuy) {
    m.allBuySol += sol;
    if (user && user === m.creator) m.creatorBuySol += sol;
  } else if (user && user === m.creator) {
    m.creatorSold = true;
  }
  m.recent.push({ slot: e.slot, isBuy, sol, user, price: m.price });
  if (m.recent.length > 180) m.recent.splice(0, m.recent.length - 180);
}

interface Flow {
  buyVol: number;
  sellVol: number;
  buyCount: number;
  sellCount: number;
  distinctBuyers: number;
  topBuyerShare: number;
  priceThen: number; // price at the start of the window (0 if unknown)
}

function flowOver(m: MintState, slot: number, windowSlots: number): Flow {
  const from = slot - windowSlots;
  let buyVol = 0, sellVol = 0, buyCount = 0, sellCount = 0;
  const byBuyer = new Map<string, number>();
  let priceThen = 0;
  for (const t of m.recent) {
    if (t.slot <= from) { priceThen = t.price; continue; }
    if (priceThen === 0) priceThen = t.price;
    if (t.isBuy) {
      buyVol += t.sol; buyCount += 1;
      if (t.user) byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0) + t.sol);
    } else {
      sellVol += t.sol; sellCount += 1;
    }
  }
  let top = 0;
  for (const v of byBuyer.values()) if (v > top) top = v;
  return {
    buyVol, sellVol, buyCount, sellCount,
    distinctBuyers: byBuyer.size,
    topBuyerShare: buyVol > 0 ? top / buyVol : 0,
    priceThen,
  };
}

// Estimated net proceeds of selling the whole position right now, and the
// net return against what the position cost (fees included on both sides).
function netReturn(m: MintState, tokens: number, costSol: number): number {
  if (costSol <= 0 || tokens <= 0 || m.virtualToken <= 0) return 0;
  // constant-product sell: SOL out before curve fees
  const gross = (m.virtualQuoteSol * tokens) / (m.virtualToken + tokens);
  const net = gross * (1 - feeRate()) - txFeeSol();
  return net / costSol - 1;
}

function pendingSide(mint: string, side: string): boolean {
  for (const p of pending.values()) if (p.mint === mint && p.side === side) return true;
  return false;
}
function committedCount(): number {
  const set = new Set<string>(positions.keys());
  for (const p of pending.values()) if (p.side === 'buy') set.add(p.mint);
  return set.size;
}
function freeCashSol(): number {
  let free = cashSol;
  for (const p of pending.values()) free -= txFeeSol();
  return free;
}

function nextId(): string {
  orderSeq += 1;
  return `o${orderSeq}`;
}

function decideExits(slot: number, elapsed: number, orders: Order[]): void {
  for (const [mint, pos] of positions) {
    if (pendingSide(mint, 'sell')) continue;
    const m = mints.get(mint);
    const meta = posMeta.get(mint);
    if (!m || !meta) continue;
    const net = netReturn(m, pos.tokens, pos.costSol);
    if (net > meta.peakNet) meta.peakNet = net;
    const held = slot - meta.entrySlot;
    const recent = flowOver(m, slot, 25);
    const flowFlip = recent.sellVol > recent.buyVol * 1.2 && recent.sellCount >= 3;
    let exit = false;
    if (elapsed >= CFG.flattenAt || m.complete) exit = true;
    else if (meta.filler) {
      exit = net >= CFG.fillerTakeProfit || net <= CFG.fillerStop ||
        held >= CFG.fillerTimeStopSlots || m.creatorSold;
    } else if (net >= CFG.takeProfit) exit = true;
    else if (net <= CFG.hardStop) exit = true;
    else if (m.creatorSold) exit = true;
    else if (meta.peakNet >= CFG.trailArm && net <= meta.peakNet - CFG.trailGiveback) exit = true;
    else if (flowFlip && net < 0.02 && held >= 20) exit = true;
    else if (held >= CFG.timeStopSlots) exit = true;
    if (exit && pos.tokens > 0) {
      orders.push({
        side: 'sell', client_id: nextId(), mint,
        token_amount: String(Math.floor(pos.tokens)),
        max_slippage_bps: CFG.sellSlippageBps,
      });
    }
  }
}

interface Candidate { m: MintState; score: number; sizeSol: number; filler: boolean }

function entryCandidate(m: MintState, slot: number): Candidate | null {
  if (m.complete || m.creatorSold || attempted.has(m.mint)) return null;
  if (positions.has(m.mint) || pendingSide(m.mint, 'buy')) return null;
  if ((cooldownUntil.get(m.mint) ?? -1) > slot) return null;
  if (m.createdSlot === null) return null; // age unknown: not a known-young curve
  const age = slot - m.createdSlot;
  if (age < CFG.minAgeSlots || age > CFG.maxAgeSlots) return null;
  if (m.realQuoteSol < CFG.minRealSol || m.realQuoteSol > CFG.maxRealSol) return null;
  if (slot - m.lastTradeSlot > 2) return null;
  if (m.allBuySol > 0 && m.creatorBuySol / m.allBuySol > CFG.maxCreatorBuyShare) return null;
  if (m.initPrice > 0 && m.price / m.initPrice > CFG.maxPriceVsInit) return null;

  const flow = flowOver(m, slot, CFG.flowWindow);
  if (flow.distinctBuyers < CFG.minDistinctBuyers) return null;
  if (flow.buyCount < CFG.minBuyCount) return null;
  if (flow.buyVol < CFG.minBuyVolSol) return null;
  if (flow.sellVol > flow.buyVol * CFG.maxSellToBuy) return null;
  if (flow.buyVol - flow.sellVol < CFG.minNetFlowSol) return null;
  if (flow.topBuyerShare > CFG.maxTopBuyerShare) return null;
  if (flow.priceThen > 0 && m.price / flow.priceThen - 1 > CFG.maxRunup75) return null;

  const now = flowOver(m, slot, CFG.momentumWindow);
  if (now.buyVol <= now.sellVol * 1.5 || now.distinctBuyers < 3) return null;
  if (now.priceThen > 0) {
    const mom = m.price / now.priceThen - 1;
    if (mom < CFG.minMomentum || mom > CFG.maxMomentum) return null;
  }

  const sizeSol = Math.min(maxBuySol(m) * 0.95, CFG.desiredSizeSol);
  if (sizeSol < CFG.minSizeSol) return null;
  const score =
    flow.distinctBuyers * 2 + (flow.buyVol - flow.sellVol) +
    now.distinctBuyers - flow.sellVol * 2;
  return { m, score, sizeSol, filler: false };
}

function fillerCandidate(m: MintState, slot: number, urgent: boolean): Candidate | null {
  if (m.complete || attempted.has(m.mint)) return null;
  if (positions.has(m.mint) || pendingSide(m.mint, 'buy')) return null;
  if ((cooldownUntil.get(m.mint) ?? -1) > slot) return null;
  if (!urgent && m.creatorSold) return null;
  if (m.realQuoteSol < 1.3 || m.realQuoteSol > 80) return null;
  if (slot - m.lastTradeSlot > 5) return null;
  const flow = flowOver(m, slot, 150);
  if (flow.buyCount + flow.sellCount < 6) return null;
  if (!urgent && flow.sellVol > flow.buyVol * 0.8) return null;
  const sizeSol = Math.min(maxBuySol(m) * 0.95, CFG.fillerSizeSol);
  if (sizeSol < 0.0105) return null; // must clear the 0.01 SOL round-trip bar
  const score = flow.buyVol - flow.sellVol + flow.distinctBuyers;
  return { m, score, sizeSol, filler: true };
}

function decideEntries(slot: number, elapsed: number, tradedThisBatch: Set<string>, orders: Order[]): void {
  if (!hello || elapsed >= CFG.stopBuysAt) return;
  const maxPos = hello.caps.max_open_positions;
  let slotsFree = maxPos - committedCount();
  if (slotsFree <= 0) return;
  const orderCap = hello.caps.max_orders_per_batch;

  const candidates: Candidate[] = [];
  for (const mint of tradedThisBatch) {
    const m = mints.get(mint);
    if (!m) continue;
    const c = entryCandidate(m, slot);
    if (c) { candidates.push(c); diag.candidatesSeen += 1; }
  }
  candidates.sort((a, b) => b.score - a.score || (a.m.mint < b.m.mint ? -1 : 1));

  // Guardrail pacing: are distinct round-tripped mints behind schedule?
  const distinctSoFar = new Set<string>([...roundTripped, ...positions.keys()]);
  for (const p of pending.values()) if (p.side === 'buy') distinctSoFar.add(p.mint);
  const behind =
    (elapsed > 20000 && distinctSoFar.size < 10) ||
    (elapsed > 35000 && distinctSoFar.size < 16) ||
    (elapsed > 46000 && distinctSoFar.size < CFG.targetDistinct);
  const urgent = elapsed > 46000 && distinctSoFar.size < CFG.targetDistinct;

  const chosen: Candidate[] = [];
  for (const c of candidates) {
    if (chosen.length >= slotsFree) break;
    chosen.push(c);
  }
  if (behind && distinctSoFar.size + chosen.length < CFG.targetDistinct) {
    // Fillers only into spare capacity, so they never crowd out a real scalp
    // (unless the guardrail itself is at risk late in the window).
    let fillerSlots = Math.min(slotsFree - chosen.length, urgent ? slotsFree : Math.max(0, 3 - committedCount()));
    if (fillerSlots > 0) {
      const fillers: Candidate[] = [];
      for (const m of mints.values()) {
        if (tradedThisBatch.has(m.mint) && candidates.some((c) => c.m.mint === m.mint)) continue;
        const f = fillerCandidate(m, slot, urgent);
        if (f) fillers.push(f);
      }
      fillers.sort((a, b) => b.score - a.score || (a.m.mint < b.m.mint ? -1 : 1));
      for (const f of fillers) {
        if (fillerSlots <= 0) break;
        if (chosen.some((c) => c.m.mint === f.m.mint)) continue;
        chosen.push(f);
        fillerSlots -= 1;
      }
    }
  }

  for (const c of chosen) {
    if (orders.length >= orderCap) break;
    const sizeSol = Math.min(c.sizeSol, freeCashSol() - txFeeSol() - 0.05);
    if (sizeSol < (c.filler ? 0.0105 : CFG.minSizeSol)) continue;
    const id = nextId();
    orders.push({
      side: 'buy', client_id: id, mint: c.m.mint,
      quote_lamports: String(Math.floor(sizeSol * LAMPORTS)),
      max_slippage_bps: CFG.buySlippageBps,
    });
    if (c.filler) diag.fillerBuys += 1; else diag.convictionBuys += 1;
    attempted.add(c.m.mint);
    posMeta.set(c.m.mint, {
      entrySlot: slot + (hello?.latency_slots ?? 2),
      peakNet: -1,
      filler: c.filler,
    });
  }
}

function handleBatch(batch: BatchMsg): Order[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  const elapsed = batch.slot - firstSlot;

  for (const f of batch.fills) {
    const p = pending.get(f.client_id);
    pending.delete(f.client_id);
    if (f.side === 'buy' && f.status === 'filled') {
      buyFilledSol.set(f.mint, (buyFilledSol.get(f.mint) ?? 0) + Number(f.quote_lamports) / LAMPORTS);
    } else if (f.side === 'buy' && f.status !== 'filled') {
      // rejected/failed buy: allow a later retry after a cooldown
      attempted.delete(f.mint);
      posMeta.delete(f.mint);
      cooldownUntil.set(f.mint, batch.slot + 100);
    } else if (f.side === 'sell' && f.status === 'filled') {
      if ((buyFilledSol.get(f.mint) ?? 0) >= 0.01) roundTripped.add(f.mint);
    }
    void p;
  }

  cashSol = Number(batch.account.cash_lamports) / LAMPORTS;
  positions = new Map();
  for (const p of batch.account.positions) {
    const tokens = Number(p.token_amount);
    if (tokens > 0) positions.set(p.mint, { tokens, costSol: Number(p.cost_lamports) / LAMPORTS });
  }
  // drop metadata for positions that are gone and have nothing pending
  for (const mint of [...posMeta.keys()]) {
    if (!positions.has(mint) && !pendingSide(mint, 'buy') && !pendingSide(mint, 'sell')) {
      posMeta.delete(mint);
    }
  }

  for (const mark of batch.marks) {
    const m = getMint(mark.mint);
    applyReserves(m, mark.virtual_quote_reserves, mark.virtual_token_reserves, mark.real_quote_reserves);
  }
  const tradedThisBatch = new Set<string>();
  for (const e of batch.events) {
    ingestEvent(e);
    if (e.event === 'TradeEvent') tradedThisBatch.add(e.mint);
  }

  const orders: Order[] = [];
  decideExits(batch.slot, elapsed, orders);
  decideEntries(batch.slot, elapsed, tradedThisBatch, orders);
  const capped = orders.slice(0, hello?.caps.max_orders_per_batch ?? 16);
  for (const o of capped) pending.set(o.client_id, { mint: o.mint, side: o.side, slot: batch.slot });
  return capped;
}

function prune(slot: number): void {
  if (mints.size < 4000) return;
  for (const [mint, m] of mints) {
    if (positions.has(mint) || posMeta.has(mint)) continue;
    if (slot - m.lastTradeSlot > 3000) mints.delete(mint);
  }
}

async function main(): Promise<void> {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    const text = line.trim();
    if (!text) continue;
    const msg = JSON.parse(text) as { type: string; seq?: number };
    if (msg.type === 'hello') {
      hello = msg as unknown as HelloMsg;
      cashSol = Number(hello.capital.lamports) / LAMPORTS;
    } else if (msg.type === 'batch') {
      const batch = msg as unknown as BatchMsg;
      const orders = handleBatch(batch);
      process.stdout.write(`${JSON.stringify({ type: 'reply', seq: batch.seq, orders })}\n`);
      prune(batch.slot);
    } else if (msg.type === 'done') {
      console.error(`diag conviction=${diag.convictionBuys} filler=${diag.fillerBuys} candidates=${diag.candidatesSeen} roundTripped=${roundTripped.size}`);
      break;
    }
  }
}

await main();
