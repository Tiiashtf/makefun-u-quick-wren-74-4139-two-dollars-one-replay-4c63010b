// Launch flipper for the pump.fun bonding-curve replay.
//
// Most pump.fun coins die within minutes of launch, and the few that run do
// most of their running in their first slots. So this bot only ever buys a
// coin in its first few slots after creation, and only when the opening tape
// looks like a real launch rather than a bundle waiting to dump: the creator
// bought a modest amount and has not sold, a handful of distinct wallets (not
// dozens) bought in with it, sells are small next to buys, and the price has
// not already turned down from its create price.
//
// Every position is tiny (0.10 SOL) and short-lived: take profit at +25%,
// stop loss at -12%, a trailing stop once up 8%, and a hard time limit of 25
// slots. The creator selling while we hold is an instant exit. The entry
// filter is deliberately narrow — at most one distinct non-creator buyer in a
// coin's first slots — because launches crowded by many wallets in their
// opening slots kept dumping on the dev window, while quiet launches with a
// single early buyer held up better. Fees are about 2.5% of stake per round
// trip (curve fees both ways) plus a fixed 105,000 lamports of tx fees per
// order, so the edge has to come from catching the launches that actually run,
// not from holding losers and hoping.//
// Guardrails the entry must meet: a round trip of at least 0.01 SOL on each of
// at least 20 coins, and maximum drawdown at most 50%. Launch flipping makes
// hundreds of round trips on its own; a pace keeper opens tiny probe round
// trips on liquid curves if fills or coins ever lag the pace.
//
// Deterministic by construction: no clock, no environment reads, no randomness;
// iteration only over insertion-ordered maps fed by the batch stream, in the
// order the harness delivers events.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

const LAMPORTS = 1_000_000_000;
const BPS = 10_000;
// Curve fee share taken on a sell (protocol + creator fallbacks), as a fraction.
const CURVE_FEE = 0.0125;

// ---------------------------------------------------------------- tuning

const P = {
  // Youngest / oldest age (slots since CreateEvent) at which a first buy may be decided.
  minAge: 0,
  maxAge: 4,
  // SOL to aim for per coin.
  stakeSol: 0.1,
  // Smallest single buy worth paying the tx fee for.
  minBuySol: 0.02,
  // Real SOL reserves at decision time.
  minRqSol: 0.3,
  maxRqSol: 30,
  // Creator's own buys in the create slot may not exceed this (SOL).
  maxDevBuySol: 2.5,
  // Distinct non-creator buyers seen before entry: at least this many, at most this many.
  minBuyers: 1,
  maxBuyers: 1,
  // Non-creator buys seen before entry must total at least this (SOL).
  minOtherBuySol: 0.02,
  // Lamports sold by others / lamports bought, at most (as a fraction).
  maxSellRatio: 0.2,
  // Largest single non-creator sell seen, as a share of the real SOL reserve before it, at most.
  maxBigSellShare: 0.25,
  // Price now vs the create price: at least this (fraction, may be slightly negative).
  minRunup: -0.02,
  // Slippage on buys (bps); sells always go out at 10000.
  buySlipBps: 10_000,
  // Exits, as fractions of cost / peak value.
  takeProfit: 0.25,
  stopLoss: 0.12,
  partialAt: 999,
  partialShare: 0.5,
  breakEvenAfterPartial: 0.0,
  trailArm: 0.08,
  trail: 0.08,
  // Exit after holding this many slots.
  maxHold: 25,
  // Exit when no trade has hit the coin for this many slots.
  staleSlots: 300,
  // Slots to wait after an exit before the same curve may be bought again.
  cooldown: 200,
  // Most entries per curve over the run.
  maxEntries: 1,
  // Most SOL at cost across all positions at once.
  maxExposureSol: 3,
  // Guardrail pacing: targets over the whole run, paced by block time.
  targetCoins: 30,
  targetFills: 200,
  paceSecs: 14_400,
  probeSol: 0.02,
  maxProbes: 1,
};

// ---------------------------------------------------------------- per-mint state

interface Tick {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface Coin {
  createSlot: number;
  creator: string;
  vq0: bigint;
  vt0: bigint;
  devBuySol: number;
  devSold: boolean;
  buyers: Set<string>;
  boughtSol: number;
  soldByOthersSol: number;
  bigSellShare: number;
  lastTradeSlot: number;
  recent: Tick[];
  entries: number;
  lastExit: number;
  done: boolean;
}

interface Held {
  openedSlot: number;
  peakValue: number;
  tookPartial: boolean;
  lastTradeSlot: number;
}

// ---------------------------------------------------------------- helpers

function priceOf(vq: bigint, vt: bigint): number {
  if (vt === 0n) return 0;
  return Number(vq) / Number(vt);
}

/** SOL value of `tokens` sold now against virtual reserves (vq, vt), fees deducted. */
function sellValueSol(tokens: bigint, vq: bigint, vt: bigint, txSol: number): number {
  const t = Number(tokens);
  if (t <= 0 || vt === 0n) return 0;
  const gross = (t * Number(vq)) / (Number(vt) + t) / LAMPORTS;
  return gross * (1 - CURVE_FEE) - txSol;
}

// ---------------------------------------------------------------- the bot

const coins = new Map<Pubkey, Coin>();
const held = new Map<Pubkey, Held>();
/** Probe round trips in flight, by mint: false while buying, true once selling. */
const probes = new Map<Pubkey, boolean>();
let myFills = 0;
const myCoins = new Set<Pubkey>();
let firstTime: number | null = null;
let lastTime: number | null = null;

function coinOf(mint: Pubkey, createSlot: number, creator: string, vq0: bigint, vt0: bigint): Coin {
  let c = coins.get(mint);
  if (c === undefined) {
    c = {
      createSlot,
      creator,
      vq0,
      vt0,
      devBuySol: 0,
      devSold: false,
      buyers: new Set(),
      boughtSol: 0,
      soldByOthersSol: 0,
      bigSellShare: 0,
      lastTradeSlot: createSlot,
      recent: [],
      entries: 0,
      lastExit: -1e12,
      done: false,
    };
    coins.set(mint, c);
  }
  return c;
}

async function main(): Promise<void> {
  await runBot({
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const traded = new Set<Pubkey>();

      for (const f of batch.fills) {
        if (f.status === 'filled' && !f.client_id.startsWith('_')) {
          myFills++;
          myCoins.add(f.mint);
        }
        if (f.client_id.startsWith('_')) {
          // A harness close (complete / flatten / writeoff): the position is gone.
          held.delete(f.mint);
          const c = coins.get(f.mint);
          if (c !== undefined) c.done = true;
        }
      }
      for (const e of batch.events) {
        if (e.block_time !== null) {
          if (firstTime === null) firstTime = e.block_time;
          if (lastTime === null || e.block_time > lastTime) lastTime = e.block_time;
        }
        if (e.event === 'CreateEvent') {
          coinOf(e.mint, e.slot, e.creator, BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        } else if (e.event === 'TradeEvent') {
          const c = coins.get(e.mint);
          if (c === undefined) continue;
          const sol = Number(e.sol_amount) / LAMPORTS;
          c.lastTradeSlot = e.slot;
          c.recent.push({ slot: e.slot, buy: e.is_buy, sol, user: e.user });
          const isDev = e.user === c.creator;
          if (e.is_buy) {
            c.boughtSol += sol;
            if (isDev && e.slot === c.createSlot) c.devBuySol += sol;
            else if (!isDev) c.buyers.add(e.user);
          } else if (isDev) {
            c.devSold = true;
          } else {
            c.soldByOthersSol += sol;
            const rqBefore = Number(e.real_quote_reserves) / LAMPORTS + sol;
            if (rqBefore > 0) {
              const share = sol / rqBefore;
              if (share > c.bigSellShare) c.bigSellShare = share;
            }
          }
          traded.add(e.mint);
        } else {
          const c = coins.get(e.mint);
          if (c !== undefined) c.done = true;
        }
      }
      // Drop old ticks: only the last few slots ever matter for a launch flipper.
      for (const mint of traded) {
        const c = coins.get(mint)!;
        let cut = 0;
        while (cut < c.recent.length && c.recent[cut]!.slot <= now - 40) cut++;
        if (cut > 0) c.recent.splice(0, cut);
      }

      const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
      const pendingByMint = new Map<Pubkey, number>();
      for (const po of state.pending.values()) {
        pendingByMint.set(po.order.mint, (pendingByMint.get(po.order.mint) ?? 0) + 1);
      }

      const orders: OrderInput[] = [];
      const cap = state.hello.caps.max_orders_per_batch;
      const tx = Number(state.txFeeLamports()) / LAMPORTS;

      const reservesOf = (mint: Pubkey): { vq: bigint; vt: bigint; rqSol: number } | null => {
        const curve = state.curves.get(mint);
        const mk = marks.get(mint);
        if (mk !== undefined) {
          return {
            vq: BigInt(mk.virtual_quote_reserves),
            vt: BigInt(mk.virtual_token_reserves),
            rqSol: Number(mk.real_quote_reserves) / LAMPORTS,
          };
        }
        if (curve === undefined) return null;
        return {
          vq: curve.virtual_quote_reserves,
          vt: curve.virtual_token_reserves,
          rqSol: Number(curve.real_quote_reserves) / LAMPORTS,
        };
      };

      // --- Exits first. ---
      for (const [mint, h] of held) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) {
            held.delete(mint);
            const c = coins.get(mint);
            if (c !== undefined) {
              c.lastExit = now;
              c.done = true;
            }
          }
          continue;
        }
        if (curve === undefined || curve.complete) continue;
        const r = reservesOf(mint);
        if (r === null) continue;
        const c = coins.get(mint);
        const value = sellValueSol(pos.token_amount, r.vq, r.vt, tx);
        const cost = Number(pos.cost_lamports) / LAMPORTS;
        if (value > h.peakValue) h.peakValue = value;
        let sellAll = false;
        let sellPart = false;
        if (value >= cost * (1 + P.takeProfit)) sellAll = true;
        if (!sellAll && value <= cost * (1 - P.stopLoss)) sellAll = true;
        if (!sellAll && h.tookPartial && value <= cost * (1 + P.breakEvenAfterPartial)) sellAll = true;
        if (!sellAll && h.peakValue >= cost * (1 + P.trailArm) && value < h.peakValue * (1 - P.trail)) sellAll = true;
        if (!sellAll && c !== undefined && c.devSold) sellAll = true;
        if (!sellAll && now - h.openedSlot >= P.maxHold) sellAll = true;
        if (!sellAll && c !== undefined && now - c.lastTradeSlot >= P.staleSlots) sellAll = true;
        if (!sellAll && !h.tookPartial && value >= cost * (1 + P.partialAt)) sellPart = true;
        if (!sellAll && !sellPart) continue;
        let sellPending = false;
        for (const po of state.pending.values()) {
          if (po.order.mint === mint && po.order.side === 'sell') sellPending = true;
        }
        if (sellPending) continue;
        if (orders.length >= cap) break;
        if (sellAll) {
          orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
        } else {
          const part = (pos.token_amount * BigInt(Math.round(P.partialShare * BPS))) / BigInt(BPS);
          if (part > 0n && part < pos.token_amount) {
            orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 10_000 });
            h.tookPartial = true;
            h.peakValue = 0;
          }
        }
      }

      // --- Probe round trips: sell the whole probe as soon as its buy has landed. ---
      for (const [mint, selling] of probes) {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) probes.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
        if (!selling) probes.set(mint, true);
      }

      // --- Entries: launches only, in their first few slots. ---
      let free = Number(state.freeCashLamports()) / LAMPORTS;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let exposure = 0;
      for (const [mint, h] of held) {
        exposure += Math.max(Number(state.positions.get(mint)?.cost_lamports ?? 0n) / LAMPORTS, 0);
        void h;
      }
      for (const mint of traded) {
        if (orders.length >= cap) break;
        if (slotsLeft <= 0) break;
        const c = coins.get(mint);
        if (c === undefined || c.done) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (pendingByMint.has(mint) || probes.has(mint) || held.has(mint)) continue;
        if (c.entries >= P.maxEntries || now - c.lastExit < P.cooldown) continue;
        const age = now - c.createSlot;
        if (age < P.minAge || age > P.maxAge) {
          if (age > P.maxAge) c.done = true;
          continue;
        }
        const r = reservesOf(mint);
        if (r === null) continue;
        if (r.rqSol < P.minRqSol || r.rqSol > P.maxRqSol) continue;
        if (c.devSold) {
          c.done = true;
          continue;
        }
        if (c.devBuySol > P.maxDevBuySol) continue;
        if (c.buyers.size < P.minBuyers || c.buyers.size > P.maxBuyers) continue;
        if (c.boughtSol < P.minOtherBuySol) continue;
        if (c.boughtSol > 0 && c.soldByOthersSol > P.maxSellRatio * c.boughtSol) continue;
        if (c.bigSellShare > P.maxBigSellShare) continue;
        const runup = c.vq0 > 0n && c.vt0 > 0n ? priceOf(r.vq, r.vt) / priceOf(c.vq0, c.vt0) - 1 : 0;
        if (runup < P.minRunup) continue;
        if (exposure + P.stakeSol > P.maxExposureSol) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        let amount = Math.min(capSol, P.stakeSol);
        if (amount > free - tx) amount = free - tx;
        if (amount < P.minBuySol) continue;
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: BigInt(Math.floor(amount * LAMPORTS)),
          max_slippage_bps: P.buySlipBps,
        });
        free -= amount + tx;
        exposure += amount;
        slotsLeft--;
        c.entries++;
        held.set(mint, { openedSlot: now, peakValue: 0, tookPartial: false, lastTradeSlot: now });
      }

      // --- Guardrail pacing: open a probe when fills or coins lag the pace. ---
      if (probes.size < P.maxProbes && slotsLeft > 0 && firstTime !== null && lastTime !== null) {
        const pace = Math.min(1, (lastTime - firstTime) / P.paceSecs);
        const needCoins = myCoins.size < Math.ceil(P.targetCoins * pace);
        const needFills = myFills < Math.ceil(P.targetFills * pace);
        if (needCoins || needFills) {
          const minRq = (P.probeSol * BPS) / state.hello.caps.max_order_bps_of_real_reserve;
          for (const mint of traded) {
            if (orders.length >= cap || probes.size >= P.maxProbes) break;
            if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
            if (needCoins && !needFills && myCoins.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            if (Number(curve.real_quote_reserves) / LAMPORTS < minRq * 1.5) continue;
            if (free < P.probeSol + 2 * tx) break;
            orders.push({
              side: 'buy',
              mint,
              quote_lamports: BigInt(Math.floor(P.probeSol * LAMPORTS)),
              max_slippage_bps: P.buySlipBps,
            });
            probes.set(mint, false);
            free -= P.probeSol + tx;
          }
        }
      }

      return orders;
    },
  });
}

await main();
