// Selective-momentum paper bot for the pumpfun-replay/v2 harness.
//
// Idea: pump.fun bonding curves either catch a burst of broad buy flow in
// their first minutes or they bleed out. This bot only buys coins that are
// already proving demand -- price rising over a short rolling window, buys
// dominating recent volume, several distinct buyers, no single wallet
// carrying the move, and enough real SOL in the curve that the harness size
// cap (1% of real reserve) still allows a meaningful ticket. It then exits
// mechanically: hard stop, take-profit, trailing stop once well in profit,
// momentum-flip exit, and a maximum hold time, so capital keeps rotating
// into fresh candidates (which also builds the >=20 distinct-coin round
// trips the guardrail asks for). Everything is a pure function of the event
// stream: no randomness, no wall clock, no network.

import { LAMPORTS_PER_SOL, runBot, type OrderInput } from './vendor/makefun-bot.ts';

// ---- sizing / risk -------------------------------------------------------
const TARGET_STAKE = 250_000_000n; // 0.25 SOL at full signal strength
const MIN_STAKE = 20_000_000n; // 0.02 SOL: safely above the 0.01 round-trip bar
const MAX_CONCURRENT = 5; // matches the harness cap; exposure <= ~1.25 SOL
const BUY_SLIPPAGE_BPS = 2_500;
const SELL_SLIPPAGE_BPS = 5_000; // exits must fill; a stuck position is worse

// ---- entry filters -------------------------------------------------------
const MIN_REAL_RESERVE = 2_000_000_000n; // 2 SOL real in curve
const MAX_REAL_RESERVE = 75_000_000_000n; // near graduation: upside mostly gone
const WINDOW_SLOTS = 750; // ~5 minutes of trades for flow stats
const MIN_RECENT_TRADES = 8;
const MIN_RECENT_BUYERS = 5;
const MIN_BUY_SHARE = 0.65;
const MIN_RECENT_BUY_VOL = 0.6; // SOL
const MIN_MOMENTUM = 0.08; // +8% across the window
const MAX_MOMENTUM = 1.6; // beyond +160% we are chasing exhaustion
const MAX_SINGLE_BUY_SHARE = 0.6;
const MAX_AGE_SLOTS = 6_000; // ~40 min since CreateEvent, when known
const MAX_DRAWDOWN_FROM_PEAK = 0.12;

// ---- exits ---------------------------------------------------------------
const STOP_LOSS = -0.18;
// Take profit a touch earlier (+35% instead of +40%) and arm the trailing
// stop sooner (+22%) with a tighter giveback (10% instead of 12%): on
// bonding curves the move from +25% to +40% is usually one or two large
// buys, and the reversal after it tends to be faster than a batch tick,
// so banking the gain / locking in ~+10% worst case beats holding out for
// the extra 5% and round-tripping to the momentum-flip exit.
const TAKE_PROFIT = 0.35;
const TRAIL_ARM = 0.22; // trailing stop arms at +22%
const TRAIL_GIVEBACK = 0.1; // ...and exits 10% below the peak value
const MAX_HOLD_SLOTS = 2_700; // ~18 min
const MAX_HOLD_WINNER_SLOTS = 5_400; // ~36 min while in profit

// ---- window management (6h ~= 54,000 slots at ~0.4s/slot) ---------------
const NO_NEW_BUYS_AFTER = 40_500; // ~4.5h in, unless round trips are short
const FORCE_EXIT_AFTER = 47_250; // ~5.25h in: flatten well before the end
const ROUND_TRIP_GOAL = 24; // guardrail is 20; keep a margin for failed fills

interface TradeRec {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
}

interface CoinStats {
  firstSlot: number;
  createdSlot: number | null;
  trades: TradeRec[];
  samples: { slot: number; price: number }[];
  firstPrice: number;
  peakPrice: number;
  lastPrice: number;
}

interface PositionMeta {
  entrySlot: number;
  peakValueRatio: number;
  exiting: boolean;
}

const coins = new Map<string, CoinStats>();
const positions = new Map<string, PositionMeta>();
const enteredMints = new Set<string>(); // buys sent (round-trip progress)
const attemptedMints = new Set<string>(); // one entry attempt per coin, ever
let startSlot: number | null = null;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  // Scale before converting so tiny prices keep precision.
  return Number((virtualQuote * 1_000_000_000n) / virtualToken) / 1e9;
}

function prune(stats: CoinStats, slot: number): void {
  const cutoff = slot - WINDOW_SLOTS;
  let drop = 0;
  while (drop < stats.trades.length && stats.trades[drop].slot < cutoff) drop++;
  if (drop > 0) stats.trades.splice(0, drop);
  let sdrop = 0;
  while (sdrop < stats.samples.length - 1 && stats.samples[sdrop].slot < cutoff) sdrop++;
  if (sdrop > 0) stats.samples.splice(0, sdrop);
}

interface Flow {
  trades: number;
  buyers: number;
  buyVol: number;
  sellVol: number;
  buyShare: number;
  biggestBuyShare: number;
  momentum: number;
}

function flowOf(stats: CoinStats): Flow {
  let buyVol = 0;
  let sellVol = 0;
  let biggestBuy = 0;
  const buyers = new Set<string>();
  for (const t of stats.trades) {
    if (t.buy) {
      buyVol += t.sol;
      buyers.add(t.user);
      if (t.sol > biggestBuy) biggestBuy = t.sol;
    } else {
      sellVol += t.sol;
    }
  }
  const total = buyVol + sellVol;
  const windowStartPrice = stats.samples.length > 0 ? stats.samples[0].price : stats.lastPrice;
  return {
    trades: stats.trades.length,
    buyers: buyers.size,
    buyVol,
    sellVol,
    buyShare: total > 0 ? buyVol / total : 0,
    biggestBuyShare: buyVol > 0 ? biggestBuy / buyVol : 1,
    momentum: windowStartPrice > 0 ? stats.lastPrice / windowStartPrice - 1 : 0,
  };
}

await runBot({
  onBatch(state, batch) {
    if (startSlot === null) startSlot = batch.slot;
    const elapsed = batch.slot - startSlot;
    const orders: OrderInput[] = [];
    const maxOrders = state.hello.caps.max_orders_per_batch;

    // Fold this batch's trades into per-coin flow stats. firstPrice tracks
    // the price at the start of the rolling window: when old trades prune
    // away we cannot recover their price, so anchor momentum to the price
    // seen when the window last emptied / the coin was first seen, and
    // refresh the anchor whenever the window is quiet.
    const touched = new Set<string>();
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        if (!coins.has(e.mint)) {
          const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
          coins.set(e.mint, {
            firstSlot: e.slot,
            createdSlot: e.slot,
            trades: [],
            samples: [{ slot: e.slot, price: p }],
            firstPrice: p,
            peakPrice: p,
            lastPrice: p,
          });
        }
        continue;
      }
      if (e.event !== 'TradeEvent') continue;
      let stats = coins.get(e.mint);
      const p = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      if (stats === undefined) {
        stats = {
          firstSlot: e.slot,
          createdSlot: null,
          trades: [],
          samples: [{ slot: e.slot, price: p }],
          firstPrice: p,
          peakPrice: p,
          lastPrice: p,
        };
        coins.set(e.mint, stats);
      }
      prune(stats, e.slot);
      if (stats.trades.length === 0) stats.firstPrice = stats.lastPrice > 0 ? stats.lastPrice : p;
      stats.trades.push({
        slot: e.slot,
        buy: e.is_buy,
        sol: Number(BigInt(e.sol_amount)) / Number(LAMPORTS_PER_SOL),
        user: e.user,
      });
      stats.samples.push({ slot: e.slot, price: p });
      stats.lastPrice = p;
      if (p > stats.peakPrice) stats.peakPrice = p;
      touched.add(e.mint);
    }

    // Register fills into position metadata / round-trip progress.
    for (const f of batch.fills) {
      if (f.side === 'buy' && f.status === 'filled') {
        enteredMints.add(f.mint);
        if (!positions.has(f.mint)) {
          positions.set(f.mint, { entrySlot: batch.slot, peakValueRatio: 1, exiting: false });
        }
      }
      if (f.side === 'sell' && f.status !== 'filled') {
        const meta = positions.get(f.mint);
        if (meta) meta.exiting = false; // retry the exit next batch
      }
    }
    // Drop metadata for positions the account no longer holds.
    for (const mint of [...positions.keys()]) {
      if (!state.positions.has(mint)) positions.delete(mint);
    }

    // ---- exits first: they free slots and cash for new entries ----------
    const pendingSell = new Set<string>();
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell') pendingSell.add(p.order.mint);
    }
    for (const [mint, holding] of state.positions) {
      if (orders.length >= maxOrders) break;
      if (pendingSell.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const meta = positions.get(mint) ?? {
        entrySlot: batch.slot,
        peakValueRatio: 1,
        exiting: false,
      };
      positions.set(mint, meta);
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      const value = Number(holding.token_amount) * price; // lamport-ish scale
      const cost = Number(holding.cost_lamports);
      const ratio = cost > 0 ? value / cost : 1;
      if (ratio > meta.peakValueRatio) meta.peakValueRatio = ratio;
      const pnl = ratio - 1;
      const held = batch.slot - meta.entrySlot;
      const stats = coins.get(mint);
      const flow = stats ? flowOf(stats) : null;

      let exit = false;
      if (elapsed >= FORCE_EXIT_AFTER) exit = true;
      else if (pnl <= STOP_LOSS) exit = true;
      else if (pnl >= TAKE_PROFIT) exit = true;
      else if (meta.peakValueRatio >= 1 + TRAIL_ARM && ratio <= meta.peakValueRatio * (1 - TRAIL_GIVEBACK)) exit = true;
      else if (held >= MAX_HOLD_SLOTS && pnl < 0.1) exit = true;
      else if (held >= MAX_HOLD_WINNER_SLOTS) exit = true;
      else if (flow !== null && flow.trades >= 6 && flow.buyShare <= 0.3 && pnl < 0.05 && held >= 300) exit = true;

      if (exit && holding.token_amount > 0n) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
        meta.exiting = true;
      }
    }

    // ---- entries ---------------------------------------------------------
    const shortOnRoundTrips = enteredMints.size < ROUND_TRIP_GOAL;
    const lateRelax = elapsed > 27_000 && shortOnRoundTrips; // after ~3h
    const desperate = elapsed > NO_NEW_BUYS_AFTER && enteredMints.size < 20;
    if (elapsed < FORCE_EXIT_AFTER && (elapsed < NO_NEW_BUYS_AFTER || desperate)) {
      let slots = Math.min(MAX_CONCURRENT, state.hello.caps.max_open_positions) - state.committedPositionCount();
      let free = state.freeCashLamports();
      const tx = state.txFeeLamports();

      // Score touched coins, strongest flow first, deterministic tie-break
      // by mint string so two runs always agree byte for byte.
      const candidates: { mint: string; score: number; stake: bigint }[] = [];
      for (const mint of touched) {
        if (attemptedMints.has(mint) || state.positions.has(mint)) continue;
        const curve = state.curves.get(mint);
        const stats = coins.get(mint);
        if (curve === undefined || stats === undefined || curve.complete) continue;
        if (curve.real_quote_reserves < (desperate ? MIN_REAL_RESERVE / 2n : MIN_REAL_RESERVE)) continue;
        if (curve.real_quote_reserves > MAX_REAL_RESERVE) continue;
        if (stats.createdSlot !== null && batch.slot - stats.createdSlot > MAX_AGE_SLOTS && !desperate) continue;
        if (stats.peakPrice > 0 && stats.lastPrice < stats.peakPrice * (1 - MAX_DRAWDOWN_FROM_PEAK)) continue;

        const flow = flowOf(stats);
        const minTrades = desperate ? 4 : lateRelax ? 6 : MIN_RECENT_TRADES;
        const minBuyers = desperate ? 3 : lateRelax ? 4 : MIN_RECENT_BUYERS;
        const minShare = desperate ? 0.5 : lateRelax ? 0.58 : MIN_BUY_SHARE;
        const minVol = desperate ? 0.25 : lateRelax ? 0.4 : MIN_RECENT_BUY_VOL;
        const minMom = desperate ? 0.0 : lateRelax ? 0.04 : MIN_MOMENTUM;
        if (flow.trades < minTrades) continue;
        if (flow.buyers < minBuyers) continue;
        if (flow.buyShare < minShare) continue;
        if (flow.buyVol < minVol) continue;
        // Late-window relaxation lowers the *entry* bars (trades/buyers/
        // share/volume/momentum) to keep round trips coming, but it must
        // not relax the exhaustion guards: a coin already up >90% in the
        // window late in the session has little time left to recover from
        // a reversal before FORCE_EXIT_AFTER, and a single wallet carrying
        // >50% of buy volume can dump into our exit. So when lateRelax is
        // on, cap momentum tighter and demand broader flow instead.
        const maxMom = lateRelax && !desperate ? 0.9 : MAX_MOMENTUM;
        const maxSingle = lateRelax && !desperate ? 0.5 : MAX_SINGLE_BUY_SHARE;
        if (flow.momentum < minMom || flow.momentum > maxMom) continue;
        if (flow.biggestBuyShare > maxSingle && !desperate) continue;

        const cap = state.maxBuyLamports(mint);
        if (cap < MIN_STAKE) continue;
        // Scale stake with signal strength: momentum + buy dominance.
        const strength = Math.min(1, 0.4 + flow.momentum + (flow.buyShare - 0.5));
        let stake = BigInt(Math.floor(Number(TARGET_STAKE) * strength));
        if (desperate) stake = MIN_STAKE * 2n;
        if (stake > cap) stake = cap;
        if (stake < MIN_STAKE) continue;
        const score = flow.momentum * 2 + flow.buyShare + Math.min(1, flow.buyVol / 3);
        candidates.push({ mint, score, stake });
      }
      candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));

      for (const c of candidates) {
        if (orders.length >= maxOrders || slots <= 0) break;
        if (free < c.stake + tx) continue;
        orders.push({
          side: 'buy',
          mint: c.mint,
          quote_lamports: c.stake,
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        attemptedMints.add(c.mint);
        free -= c.stake + tx;
        slots -= 1;
      }
    }

    return orders;
  },
});
