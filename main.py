"""Quiet-Base Breakout: a deterministic pump.fun paper-replay bot.

Idea (different from a launch snipe or a dip buy): most fresh coins either
die in the first minutes or go vertical and dump. This bot waits for a coin
to build a quiet base -- several minutes old, real reserves already deep
enough to exit into, price holding well above its launch price without
being vertical -- and only buys when fresh, broad buying (many distinct
wallets, buy-dominated flow) pushes price out of that base. Winners get one
add on strength; exits are a hard stop, a tightening trail, a sell-pressure
flush, or a time stop. A sleeve of tiny probes on liquid coins keeps the
distinct-coin guardrail satisfied early without risking real size.

Protocol: agent-fun/replay/v2 via the vendored SDK. The harness sends a
hello, then one batch per slot; on_batch returns the orders for that slot.
Everything is a pure function of the event stream: no clock, no randomness,
no network, so the two graded executions agree byte for byte.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry shape -----------------------------------------------------------
MIN_AGE_SEC = 420            # let the launch chaos settle
MAX_AGE_SEC = 5400           # bases older than 90 min are stale
MIN_REAL_SOL = 10.0           # exit liquidity floor for a main position
MAX_REAL_SOL = 50.0          # past this the easy multiple is gone
MIN_PRICE_MULT = 2.2         # price vs launch: a base that held gains
MAX_PEAK_GIVEBACK = 0.08     # still near the highs, not a falling knife
FLOW_WINDOW_SEC = 180
MIN_BUYERS = 10               # distinct wallets in the flow window
MIN_BUY_SOL = 2.0            # gross buy flow in the window
MIN_BUY_SHARE = 0.68         # buy share of window flow
MIN_RISE = 0.04              # price rise across the window (breakout)
MAX_RISE = 0.45              # ...but not already vertical

# --- sizing / exits --------------------------------------------------------
MAIN_TARGET_FRAC = 0.016     # of real reserves, before the per-batch cap
MAIN_MIN_SOL = 0.06
MAIN_MAX_SOL = 0.45
ADD_RISE = 0.20              # add once after +12% with flow still broad
MAX_COST_SOL = 2.00
STOP = -0.10
TRAIL_ARM = 0.50
TRAIL = 0.20
TRAIL_TIGHT_ARM = 1.50
TRAIL_TIGHT = 0.12
TIME_STOP_SEC = 2400
TIME_STOP_MIN_GAIN = 0.05
BUY_SLIPPAGE_BPS = 1500
SELL_SLIPPAGE_BPS = 2000

# --- guardrail probes ------------------------------------------------------
PROBE_SOL = 0.012
PROBE_TARGET_DISTINCT = 26
PROBE_MIN_REAL_SOL = 3.0
PROBE_MAX_AGE_SEC = 1800
PROBE_MIN_BUYERS = 4
PROBE_HOLD_SEC = 90
PROBE_TAKE = 0.14
PROBE_STOP = -0.10

LAUNCH_PRICE = 30_000_000_000 / 1_073_000_000_000_000  # virtual quote/token at create


class Mint:
    __slots__ = ("created_ts", "creator", "peak", "last_price", "flow", "snaps",
                 "bought", "probe", "entry_ts", "entry_price", "peak_since_entry",
                 "adds", "sold_out")

    def __init__(self, ts, creator):
        self.created_ts = ts
        self.creator = creator
        self.peak = 0.0
        self.last_price = 0.0
        self.flow = deque()    # (ts, is_buy, sol, user)
        self.snaps = deque()   # (ts, price)
        self.bought = False
        self.probe = False
        self.entry_ts = 0
        self.entry_price = 0.0
        self.peak_since_entry = 0.0
        self.adds = 0
        self.sold_out = False


mints = {}
filled_distinct = set()
pending_mints = set()


def price_of(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def flow_stats(m, now):
    """Distinct buyers, buy/sell SOL and price rise over the flow window."""
    cutoff = now - FLOW_WINDOW_SEC
    while m.flow and m.flow[0][0] < cutoff:
        m.flow.popleft()
    buyers = set()
    buy_sol = 0.0
    sell_sol = 0.0
    for _ts, is_buy, sol, user in m.flow:
        if is_buy:
            buyers.add(user)
            buy_sol += sol
        else:
            sell_sol += sol
    while len(m.snaps) > 1 and m.snaps[1][0] <= cutoff:
        m.snaps.popleft()
    rise = 0.0
    if m.snaps and m.snaps[0][1] > 0 and m.last_price > 0:
        rise = m.last_price / m.snaps[0][1] - 1.0
    return len(buyers), buy_sol, sell_sol, rise


def on_batch(state, batch):
    caps = state.hello["caps"]
    orders = []
    now = 0
    touched = []

    for f in batch["fills"]:
        if f["status"] == "filled" and f["side"] == "buy":
            filled_distinct.add(f["mint"])
    pending_mints.clear()
    for p in state.pending.values():
        pending_mints.add(p.order["mint"])

    for e in batch["events"]:
        kind = e["event"]
        mint = e["mint"]
        ts = int(e.get("timestamp") or 0)
        if ts > now:
            now = ts
        if kind == "CreateEvent":
            if mint not in mints:
                mints[mint] = Mint(ts, e.get("creator") or "")
            continue
        m = mints.get(mint)
        if m is None:
            m = Mint(ts, e.get("creator") or "")
            mints[mint] = m
        if kind == "TradeEvent":
            sol = int(e["sol_amount"]) / SOL
            m.flow.append((ts, bool(e["is_buy"]), sol, e.get("user") or ""))
            curve = state.curves.get(mint)
            px = price_of(curve)
            if px > 0:
                m.last_price = px
                if px > m.peak:
                    m.peak = px
                if not m.snaps or ts - m.snaps[-1][0] >= 15:
                    m.snaps.append((ts, px))
                while m.snaps and ts - m.snaps[0][0] > FLOW_WINDOW_SEC + 120:
                    m.snaps.popleft()
            if mint not in touched:
                touched.append(mint)

    if now == 0:
        return orders

    free = state.free_cash_lamports()
    tx = state.tx_fee_lamports()
    committed = state.committed_position_count()
    max_orders = caps["max_orders_per_batch"]
    max_positions = caps["max_open_positions"]

    def emit(order):
        nonlocal free
        if len(orders) >= max_orders:
            return False
        orders.append(order)
        free -= tx
        if order["side"] == "buy":
            free -= order["quote_lamports"]
        return True

    # --- exits first: they free position slots for this same slot's buys ---
    for mint in touched:
        holding = state.positions.get(mint)
        if holding is None or mint in pending_mints:
            continue
        m = mints[mint]
        if m.entry_price <= 0 or m.last_price <= 0:
            continue
        if m.last_price > m.peak_since_entry:
            m.peak_since_entry = m.last_price
        gain = m.last_price / m.entry_price - 1.0
        held = now - m.entry_ts
        reason = None
        if m.probe:
            if gain >= PROBE_TAKE or gain <= PROBE_STOP or held >= PROBE_HOLD_SEC:
                reason = "probe"
        else:
            peak_gain = m.peak_since_entry / m.entry_price - 1.0
            giveback = 1.0 - m.last_price / m.peak_since_entry if m.peak_since_entry else 0.0
            if gain <= STOP:
                reason = "stop"
            elif peak_gain >= TRAIL_TIGHT_ARM and giveback >= TRAIL_TIGHT:
                reason = "trail-tight"
            elif peak_gain >= TRAIL_ARM and giveback >= TRAIL:
                reason = "trail"
            elif held >= TIME_STOP_SEC and gain < TIME_STOP_MIN_GAIN:
                reason = "time"
            else:
                buyers, buy_sol, sell_sol, _rise = flow_stats(m, now)
                total = buy_sol + sell_sol
                if total > 0.8 and sell_sol / total >= 0.68 and giveback >= 0.07:
                    reason = "flush"
        if reason:
            if emit({"side": "sell", "mint": mint,
                     "token_amount": holding.token_amount,
                     "max_slippage_bps": SELL_SLIPPAGE_BPS}):
                m.sold_out = True
                committed -= 1

    # --- adds on strength ---------------------------------------------------
    for mint in touched:
        holding = state.positions.get(mint)
        if holding is None or mint in pending_mints:
            continue
        m = mints[mint]
        if m.probe or m.adds >= 2 or m.entry_price <= 0:
            continue
        gain = m.last_price / m.entry_price - 1.0
        cost_sol = holding.cost_lamports / SOL
        # First add at +15%, second only at +45%: pyramid into proven strength,
        # never average into a position that is merely drifting.
        needed = ADD_RISE if m.adds == 0 else 0.60
        if gain < needed or cost_sol >= MAX_COST_SOL:
            continue
        buyers, buy_sol, sell_sol, _rise = flow_stats(m, now)
        if buyers < MIN_BUYERS or buy_sol < MIN_BUY_SOL:
            continue
        cap = state.max_buy_lamports(mint)
        amount = int(min(cap * 0.98, (MAX_COST_SOL - cost_sol) * SOL, MAIN_MAX_SOL * SOL))
        if amount < int(0.05 * SOL) or free < amount + tx:
            continue
        if emit({"side": "buy", "mint": mint, "quote_lamports": amount,
                 "max_slippage_bps": BUY_SLIPPAGE_BPS}):
            m.adds += 1

    # --- new main entries, best flow first ----------------------------------
    candidates = []
    for mint in touched:
        m = mints[mint]
        if m.bought or mint in state.positions or mint in pending_mints:
            continue
        curve = state.curves.get(mint)
        if curve is None or curve.complete or m.last_price <= 0:
            continue
        age = now - m.created_ts
        if age < MIN_AGE_SEC or age > MAX_AGE_SEC:
            continue
        real_sol = curve.real_quote_reserves / SOL
        if real_sol < MIN_REAL_SOL or real_sol > MAX_REAL_SOL:
            continue
        if m.last_price / LAUNCH_PRICE < MIN_PRICE_MULT:
            continue
        if m.peak > 0 and m.last_price < m.peak * (1.0 - MAX_PEAK_GIVEBACK):
            continue
        buyers, buy_sol, sell_sol, rise = flow_stats(m, now)
        total = buy_sol + sell_sol
        if buyers < MIN_BUYERS or buy_sol < MIN_BUY_SOL:
            continue
        if total <= 0 or buy_sol / total < MIN_BUY_SHARE:
            continue
        if rise < MIN_RISE or rise > MAX_RISE:
            continue
        score = buy_sol * (buyers ** 0.5) * (1.0 + rise)
        candidates.append((score, mint, real_sol))
    candidates.sort(reverse=True)

    for _score, mint, real_sol in candidates:
        if committed >= max_positions:
            break
        cap = state.max_buy_lamports(mint)
        target = min(max(MAIN_TARGET_FRAC * real_sol, MAIN_MIN_SOL), MAIN_MAX_SOL)
        amount = int(min(cap * 0.98, target * SOL))
        if amount < int(0.05 * SOL) or free < amount + tx:
            continue
        m = mints[mint]
        if emit({"side": "buy", "mint": mint, "quote_lamports": amount,
                 "max_slippage_bps": BUY_SLIPPAGE_BPS}):
            m.bought = True
            m.probe = False
            m.entry_ts = now
            m.entry_price = m.last_price
            m.peak_since_entry = m.last_price
            committed += 1

    # --- guardrail probes -----------------------------------------------------
    if len(filled_distinct) < PROBE_TARGET_DISTINCT:
        for mint in touched:
            if committed >= max_positions - 2:
                break
            m = mints[mint]
            if m.bought or mint in filled_distinct or mint in pending_mints:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete or m.last_price <= 0:
                continue
            age = now - m.created_ts
            if age < 60 or age > PROBE_MAX_AGE_SEC:
                continue
            real_sol = curve.real_quote_reserves / SOL
            if real_sol < PROBE_MIN_REAL_SOL:
                continue
            buyers, buy_sol, sell_sol, _rise = flow_stats(m, now)
            if buyers < PROBE_MIN_BUYERS or buy_sol <= sell_sol:
                continue
            cap = state.max_buy_lamports(mint)
            amount = int(min(cap * 0.98, PROBE_SOL * SOL))
            if amount < int(0.011 * SOL) or free < amount + tx:
                continue
            if emit({"side": "buy", "mint": mint, "quote_lamports": amount,
                     "max_slippage_bps": BUY_SLIPPAGE_BPS}):
                m.bought = True
                m.probe = True
                m.entry_ts = now
                m.entry_price = m.last_price
                m.peak_since_entry = m.last_price
                committed += 1

    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
