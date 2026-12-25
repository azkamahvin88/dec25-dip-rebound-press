// Dip-Rebound Press v2 — deterministic pump.fun paper-trading bot.
//
// Thesis: fresh curves mostly die, so never snipe a launch. Wait for a coin
// that already pulled a crowd (real reserve once reached a meaningful size,
// many distinct buyers) and is still trading near its peak, and only buy
// when fresh buy flow from several distinct wallets is visibly returning
// without a vertical chase. Press in clips while that flow persists, bank
// most of the position at the first real multiple, and recycle capital
// fast with a trailing stop, a hard stop, a flow-flip exit and time stops.
// Tuning history on the dev window, honestly: the first version pressed
// too hard into deep dips, concentrated into ten coins and lost 3.66 SOL;
// deep-dip and strong-flow variants also lost. Near-peak entries with an
// early bank were the only family that finished the dev window positive.
//
// Pure function of the event stream: no clock, no randomness, no network,
// no files. Same data in, byte-identical action log out.

import { createInterface } from "node:readline";

const P = {
  // Entry gate: proven coin still near its peak (a shallow dip at most),
  // with returning crowd flow. Deep-dip entries were tested on the dev
  // window and lost; near-peak momentum with an early bank did not.
  minPeakRealSol: 8,
  minRealSol: 4.5,
  maxRealSol: 75,
  dipMin: 0,
  dipMax: 0.08,
  flowSlots: 700,
  minFlowBuys: 7,
  minFlowBuyers: 5,
  flowRatio: 1.25,
  minFlowNetSol: 0.25,
  maxChase: 0.2,
  minAgeSlots: 120,
  cooldownSlots: 600,
  minBuyers: 18,
  // Sizing: repeated clips while flow persists, capped per position.
  clipReserveFrac: 0.008,
  clipCashFrac: 0.1,
  clipEquityFrac: 0.08,
  maxPositionEquityFrac: 0.18,
  maxAdds: 8,
  addGapSlots: 20,
  // Exits: bank most of the position at the first real multiple, then
  // staged banks, a trailing stop, and a hard stop for the rest.
  bank1Mult: 1.08,
  bank1Frac: 0.7,
  bank2Mult: 2.0,
  bank2Frac: 0.45,
  bank3Mult: 3.2,
  bank3Frac: 0.5,
  trailArmMult: 1.22,
  trailDrop: 0.09,
  stopMult: 0.8,
  flowFlipRatio: 2.2,
  flowFlipMinSells: 7,
  timeStopSlots: 18000,
  timeStopWeakSlots: 9000,
  // Risk: de-risk long before the 50% drawdown guardrail.
  ddSoft: 0.18,
  ddHard: 0.28,
  lateSlots: 200000,
};

const LAMPORTS = 1e9;

interface TradeRec {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface Coin {
  mint: string;
  creator: string;
  createdSlot: number;
  complete: boolean;
  price: number;
  peakPrice: number;
  dipLowPrice: number;
  realSol: number;
  peakRealSol: number;
  lastSlot: number;
  buyers: Set<string>;
  creatorBuySol: number;
  creatorSellSol: number;
  recent: TradeRec[];
  samples: { slot: number; price: number }[];
  lastExitSlot: number;
}

interface Pos {
  mint: string;
  tokens: bigint;
  costSol: number;
  firstSlot: number;
  peakPrice: number;
  bankStage: number;
  adds: number;
  lastAddSlot: number;
}

const coins = new Map<string, Coin>();
const positions = new Map<string, Pos>();
const pending = new Map<string, { mint: string; side: string }>();
const boughtMints = new Set<string>();
let cashSol = 10;
let firstSlot = -1;
let peakEquity = 10;
let orderSeq = 0;
let maxOpen = 5;
let maxPerBatch = 16;
let currentSlot = 0;

function priceOf(vQuote: string, vToken: string): number {
  const q = Number(vQuote);
  const t = Number(vToken);
  if (!(q > 0) || !(t > 0)) return 0;
  return (q / t) * 1e6;
}

function getCoin(mint: string, slot: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint,
      creator: "",
      createdSlot: slot,
      complete: false,
      price: 0,
      peakPrice: 0,
      dipLowPrice: 0,
      realSol: 0,
      peakRealSol: 0,
      lastSlot: slot,
      buyers: new Set<string>(),
      creatorBuySol: 0,
      creatorSellSol: 0,
      recent: [],
      samples: [],
      lastExitSlot: -1e9,
    };
    coins.set(mint, c);
  }
  return c;
}

function notePrice(c: Coin, slot: number, price: number, realSol: number): void {
  if (price > 0) {
    c.price = price;
    if (price > c.peakPrice) {
      c.peakPrice = price;
      c.dipLowPrice = price;
    } else if (c.dipLowPrice === 0 || price < c.dipLowPrice) {
      c.dipLowPrice = price;
    }
    const last = c.samples[c.samples.length - 1];
    if (!last || slot - last.slot >= 25) {
      c.samples.push({ slot, price });
      if (c.samples.length > 240) c.samples.splice(0, c.samples.length - 240);
    }
  }
  if (realSol >= 0) {
    c.realSol = realSol;
    if (realSol > c.peakRealSol) c.peakRealSol = realSol;
  }
  c.lastSlot = slot;
}

function priceAgo(c: Coin, slot: number, back: number): number {
  const target = slot - back;
  let best = 0;
  for (const s of c.samples) {
    if (s.slot <= target) best = s.price;
    else break;
  }
  return best;
}

interface Flow {
  buys: number;
  sells: number;
  buyers: number;
  buySol: number;
  sellSol: number;
}

function recentFlow(c: Coin, slot: number): Flow {
  const from = slot - P.flowSlots;
  let buys = 0;
  let sells = 0;
  let buySol = 0;
  let sellSol = 0;
  const buyers = new Set<string>();
  for (let i = c.recent.length - 1; i >= 0; i--) {
    const r = c.recent[i];
    if (r.slot < from) break;
    if (r.buy) {
      buys++;
      buySol += r.sol;
      buyers.add(r.user);
    } else {
      sells++;
      sellSol += r.sol;
    }
  }
  return { buys, sells, buyers: buyers.size, buySol, sellSol };
}

function positionValueSol(p: Pos): number {
  const c = coins.get(p.mint);
  if (!c || c.price <= 0) return p.costSol;
  // tokens are 6-decimal base units and price is scaled by 1e6, so the
  // lamport value is tokens * price / 1e6; divide by 1e9 again for SOL.
  // Haircut for the curve fees a sale would pay.
  return ((Number(p.tokens) * c.price) / 1e15) * 0.9875;
}

function equitySol(): number {
  let eq = cashSol;
  for (const p of positions.values()) eq += positionValueSol(p);
  return eq;
}

function hasPending(mint: string, side?: string): boolean {
  for (const o of pending.values()) {
    if (o.mint === mint && (side === undefined || o.side === side)) return true;
  }
  return false;
}

type Order = Record<string, unknown>;

function buyOrder(mint: string, sol: number): Order {
  orderSeq++;
  const id = "b" + orderSeq;
  pending.set(id, { mint, side: "buy" });
  return {
    side: "buy",
    client_id: id,
    mint,
    quote_lamports: String(Math.max(1, Math.floor(sol * LAMPORTS))),
    max_slippage_bps: 1600,
  };
}

function sellOrder(mint: string, tokens: bigint): Order {
  orderSeq++;
  const id = "s" + orderSeq;
  pending.set(id, { mint, side: "sell" });
  return {
    side: "sell",
    client_id: id,
    mint,
    token_amount: tokens.toString(),
    max_slippage_bps: 2500,
  };
}

function applyFill(f: any): void {
  pending.delete(f.client_id);
  if (f.status !== "filled") return;
  const mint: string = f.mint;
  if (f.side === "buy") {
    boughtMints.add(mint);
    const spent = Number(f.quote_lamports) / LAMPORTS;
    const got = BigInt(f.token_amount);
    let p = positions.get(mint);
    if (!p) {
      const c = coins.get(mint);
      p = {
        mint,
        tokens: 0n,
        costSol: 0,
        firstSlot: f.slot,
        peakPrice: c ? c.price : 0,
        bankStage: 0,
        adds: 0,
        lastAddSlot: f.slot,
      };
      positions.set(mint, p);
    }
    p.tokens += got;
    p.costSol += spent;
    p.adds++;
    p.lastAddSlot = f.slot;
  } else {
    const sold = BigInt(f.token_amount);
    const p = positions.get(mint);
    if (p) {
      const frac = p.tokens > 0n ? Number(sold) / Number(p.tokens) : 1;
      p.tokens -= sold;
      p.costSol *= Math.max(0, 1 - frac);
      if (p.tokens <= 0n) {
        positions.delete(mint);
        const c = coins.get(mint);
        if (c) c.lastExitSlot = f.slot;
      }
    }
  }
}

function syncAccount(account: any): void {
  if (!account) return;
  cashSol = Number(account.cash_lamports) / LAMPORTS;
  const seen = new Set<string>();
  for (const pos of account.positions ?? []) {
    seen.add(pos.mint);
    const tokens = BigInt(pos.token_amount);
    const cost = Number(pos.cost_lamports) / LAMPORTS;
    let p = positions.get(pos.mint);
    if (!p) {
      const c = coins.get(pos.mint);
      p = {
        mint: pos.mint,
        tokens,
        costSol: cost,
        firstSlot: currentSlot,
        peakPrice: c ? c.price : 0,
        bankStage: 0,
        adds: 1,
        lastAddSlot: currentSlot,
      };
      positions.set(pos.mint, p);
    } else {
      p.tokens = tokens;
      if (cost > 0) p.costSol = cost;
    }
  }
  for (const mint of [...positions.keys()]) {
    if (!seen.has(mint) && !hasPending(mint, "buy")) positions.delete(mint);
  }
}

function entryScore(c: Coin, slot: number, relaxed: boolean): number {
  if (c.complete || c.price <= 0 || c.peakPrice <= 0) return -1;
  if (slot - c.createdSlot < P.minAgeSlots) return -1;
  if (slot - c.lastExitSlot < P.cooldownSlots) return -1;
  if (c.peakRealSol < (relaxed ? 4 : P.minPeakRealSol)) return -1;
  if (c.realSol < (relaxed ? 3 : P.minRealSol) || c.realSol > P.maxRealSol) return -1;
  const dip = 1 - c.price / c.peakPrice;
  if (dip < (relaxed ? 0.04 : P.dipMin) || dip > P.dipMax) return -1;
  // A creator dumping into the crowd is a veto, not a dip to buy.
  if (c.creatorSellSol > 0.6 && c.creatorSellSol > c.creatorBuySol * 0.8) return -1;
  if (c.buyers.size < (relaxed ? 12 : P.minBuyers)) return -1;
  const flow = recentFlow(c, slot);
  if (flow.buys < (relaxed ? 5 : P.minFlowBuys)) return -1;
  if (flow.buyers < (relaxed ? 4 : P.minFlowBuyers)) return -1;
  if (flow.buySol < flow.sellSol * P.flowRatio) return -1;
  if (flow.buySol - flow.sellSol < (relaxed ? 0.12 : P.minFlowNetSol)) return -1;
  // Rebound confirmation: price has lifted off the dip low.
  if (c.dipLowPrice > 0 && c.price < c.dipLowPrice * 1.015) return -1;
  // Never chase a vertical move; the dip is the entry, not the spike.
  const ago = priceAgo(c, slot, 120);
  if (ago > 0 && c.price / ago - 1 > P.maxChase) return -1;

  const dipSweet = 1 - Math.abs(dip - 0.2) / 0.2;
  const crowd = Math.min(2, c.buyers.size / 50);
  const flowScore = Math.min(2, ((flow.buySol - flow.sellSol) / Math.max(1, c.realSol)) * 6);
  const proven = Math.min(1.5, c.peakRealSol / 35);
  return dipSweet * 2 + crowd + flowScore + proven + flow.buyers / 20;
}

function clipSol(c: Coin, eq: number, dd: number): number {
  let clip = Math.min(c.realSol * P.clipReserveFrac, cashSol * P.clipCashFrac, eq * P.clipEquityFrac);
  if (dd > P.ddSoft) clip *= 0.5;
  clip = Math.min(clip, Math.max(0, cashSol - 0.02));
  return clip;
}

function decide(slot: number, traded: Set<string>): Order[] {
  const orders: Order[] = [];
  const eq = equitySol();
  if (eq > peakEquity) peakEquity = eq;
  const dd = peakEquity > 0 ? 1 - eq / peakEquity : 0;
  const elapsed = firstSlot >= 0 ? slot - firstSlot : 0;
  // Guardrail: round trips on at least 20 coins. Relax early enough that
  // breadth is earned by rotation, not by a desperate late scramble.
  const relaxed =
    (elapsed > 50000 && boughtMints.size < 24) || (elapsed > 110000 && boughtMints.size < 20);

  // Exits first: freeing a slot matters more than opening one.
  for (const p of [...positions.values()]) {
    if (orders.length >= maxPerBatch) break;
    const c = coins.get(p.mint);
    if (!c || p.tokens <= 0n || hasPending(p.mint, "sell")) continue;
    if (c.price > p.peakPrice) p.peakPrice = c.price;
    const value = positionValueSol(p);
    const mult = p.costSol > 0.0001 ? value / p.costSol : 1;
    const age = slot - p.firstSlot;
    let sellFrac = 0;
    let bank = false;
    if (c.complete) {
      continue;
    } else if (mult <= P.stopMult && age > 40) {
      sellFrac = 1;
    } else if (
      p.peakPrice > 0 &&
      c.price <= p.peakPrice * (1 - P.trailDrop) &&
      mult >= 1.02
    ) {
      sellFrac = 1;
    } else if (age > P.timeStopSlots) {
      sellFrac = 1;
    } else if (age > P.timeStopWeakSlots && mult < 1.05) {
      sellFrac = 1;
    } else if (p.bankStage === 0 && mult >= P.bank1Mult) {
      sellFrac = P.bank1Frac;
      bank = true;
    } else if (p.bankStage === 1 && mult >= P.bank2Mult) {
      sellFrac = P.bank2Frac;
      bank = true;
    } else if (p.bankStage === 2 && mult >= P.bank3Mult) {
      sellFrac = P.bank3Frac;
      bank = true;
    } else if (traded.has(p.mint) && mult > 0.95) {
      const flow = recentFlow(c, slot);
      if (flow.sells >= P.flowFlipMinSells && flow.sellSol > flow.buySol * P.flowFlipRatio) {
        sellFrac = 1;
      }
    }
    if (sellFrac > 0) {
      const amt =
        sellFrac >= 1 ? p.tokens : (p.tokens * BigInt(Math.round(sellFrac * 1000))) / 1000n;
      if (amt > 0n) {
        orders.push(sellOrder(p.mint, amt));
        if (bank) p.bankStage++;
      }
    }
  }

  // Adds only to held coins that are not collapsing and still have flow.
  if (dd < P.ddHard) {
    for (const p of positions.values()) {
      if (orders.length >= maxPerBatch) break;
      const c = coins.get(p.mint);
      if (!c || !traded.has(p.mint) || hasPending(p.mint)) continue;
      if (p.adds >= P.maxAdds || slot - p.lastAddSlot < P.addGapSlots) continue;
      if (positionValueSol(p) > eq * P.maxPositionEquityFrac) continue;
      const mult = p.costSol > 0.0001 ? positionValueSol(p) / p.costSol : 1;
      if (mult < 0.92) continue;
      if (entryScore(c, slot, relaxed) < 0 && mult < 1.15) continue;
      const clip = clipSol(c, eq, dd);
      if (clip >= 0.03) orders.push(buyOrder(p.mint, clip));
    }
  }

  // Fresh entries, best score first.
  const openCount =
    positions.size +
    [...pending.values()].filter((o) => o.side === "buy" && !positions.has(o.mint)).length;
  if (openCount < maxOpen && dd < P.ddHard && elapsed < P.lateSlots && cashSol > 0.05) {
    const candidates: { c: Coin; score: number }[] = [];
    for (const mint of traded) {
      if (positions.has(mint) || hasPending(mint)) continue;
      const c = coins.get(mint);
      if (!c) continue;
      const score = entryScore(c, slot, relaxed);
      if (score >= 0) candidates.push({ c, score });
    }
    candidates.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
    let slotsLeft = maxOpen - openCount;
    for (const { c } of candidates) {
      if (slotsLeft <= 0 || orders.length >= maxPerBatch) break;
      const clip = clipSol(c, eq, dd);
      if (clip < 0.03) continue;
      orders.push(buyOrder(c.mint, clip));
      slotsLeft--;
    }
  }

  return orders.slice(0, maxPerBatch);
}

function handleBatch(msg: any): Order[] {
  currentSlot = msg.slot;
  if (firstSlot < 0) firstSlot = msg.slot;
  for (const f of msg.fills ?? []) applyFill(f);
  const traded = new Set<string>();
  for (const ev of msg.events ?? []) {
    const c = getCoin(ev.mint, ev.slot);
    if (ev.event === "CreateEvent") {
      c.creator = ev.creator ?? ev.user ?? "";
      c.createdSlot = ev.slot;
      notePrice(c, ev.slot, priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves), 0);
    } else if (ev.event === "TradeEvent") {
      traded.add(ev.mint);
      const sol = Number(ev.quote_amount ?? ev.sol_amount) / LAMPORTS;
      if (ev.is_buy) c.buyers.add(ev.user);
      if (ev.user === c.creator && c.creator) {
        if (ev.is_buy) c.creatorBuySol += sol;
        else c.creatorSellSol += sol;
      }
      c.recent.push({ slot: ev.slot, buy: !!ev.is_buy, sol, user: ev.user });
      if (c.recent.length > 400) c.recent.splice(0, c.recent.length - 400);
      notePrice(
        c,
        ev.slot,
        priceOf(ev.virtual_quote_reserves, ev.virtual_token_reserves),
        Number(ev.real_quote_reserves) / LAMPORTS,
      );
    } else if (ev.event === "CompleteEvent") {
      c.complete = true;
    }
  }
  for (const mark of msg.marks ?? []) {
    const c = getCoin(mark.mint, mark.slot);
    notePrice(
      c,
      mark.slot,
      priceOf(mark.virtual_quote_reserves, mark.virtual_token_reserves),
      Number(mark.real_quote_reserves) / LAMPORTS,
    );
    traded.add(mark.mint);
  }
  syncAccount(msg.account);
  if (coins.size > 4000) {
    for (const [mint, c] of coins) {
      if (!positions.has(mint) && currentSlot - c.lastSlot > 60000) coins.delete(mint);
      if (coins.size <= 3000) break;
    }
  }
  return decide(msg.slot, traded);
}

async function main(): Promise<void> {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    if (!line.trim()) continue;
    const msg = JSON.parse(line);
    if (msg.type === "hello") {
      cashSol = Number(msg.capital?.lamports ?? 10_000_000_000) / LAMPORTS;
      peakEquity = cashSol;
      maxOpen = msg.caps?.max_open_positions ?? 5;
      maxPerBatch = msg.caps?.max_orders_per_batch ?? 16;
    } else if (msg.type === "batch") {
      const orders = handleBatch(msg);
      process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
    } else if (msg.type === "done") {
      break;
    }
  }
}

main();
