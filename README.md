# Ladder

Turns one manual TradeLocker trade into a ladder of trades with stepped take-profits, and keeps their stop-loss in sync.

- **split**: your lot is divided — open 0.1, get 5 × 0.02 (your trade is partially closed, 4 copies open).
- **duplicate** (default): every trade gets your lot — open 0.02, get 5 × 0.02. `max_risk_pct` (per account, panel ⚙️) caps the
  whole ladder's risk at the original SL (+ `risk_slip`) to that % of the balance: max lots = pct × balance ÷ ((SL + slip) × 100).
  Copies shrink first, then fewer copies; if your trade alone is over it, no copies + a warning (your trade is never touched).
  The SL moved later doesn't change it. `max_total_lots` (fixed lots, CLI) is used only when `max_risk_pct` is 0.
- TPs every `tp_step` dollars, the last trade without a TP (runner) unless turned off.
- Move the SL of any trade → all get it within ~2s. Delete it → removed from all (or restored, `sync_sl_delete=False`).
- Move the TP of any trade that has one → all trades with a TP get that same price (they close together there); the runner stays without a TP.
- A trade too big for copies (no margin left, none opened) is not a ladder: its own SL/TP stay as you set them (no TP1, no auto SL); a one-trade group only watches it so break-even still gets `be_offset`.
- Break-even pressed in the terminal on any trade (SL = its own entry) → all trades get the worst entry among them + `be_offset`, so every one closes in profit; if the price is not 0.2$ past that yet, the SL stays at the entry and moves to + `be_offset` as soon as it is.
- Giving the SL room by hand (lower for a buy, higher for a sell, at any TP) - or pressing break-even when the SL is already in profit (still + `be_offset`) - keeps that SL and stops the automatic SL steps for that ladder, so the next TP doesn't take the room away. Moving it closer keeps the steps going.
- An SL you set that reaches the server after the trade (the ladder saw it without one and planned an auto SL) wins over the auto SL and goes to all.
- Trailing stop set in the terminal on any trade → the ladder trails all of them. TradeLocker keeps a trailing SL as a STOP order whose price is the trail distance (verified on demo 2026-12-09: trail 5 → price "5"); before, that "5" was copied to the others as a price (a buy's stop at $5 = no protection, a sell's buy stop at $5 = closed at once). Now: an SL below half the entry price is read as a distance, the automatic steps stop, and every trade (that one included) gets an absolute SL at best price − distance (buy) / + distance (sell), moved only forward in steps of `trail_step` (0.3$), never past the current price, never looser than the SL it already had. Setting a normal SL (or deleting it) on any trade ends the trailing. Needs the stream price (polling mode keeps the SL and warns). One-trade groups are left alone.
- Trailing stop from the TradeLocker app (seen on 596144 and demo 590661, 2026-12-09) is different: REST type `trailingstop` (stopPrice = level, price empty), stream orderType `TRAILING_STOP` with the current level in `price`, moving by cents. Both are read as the SL level (before, the ladder saw "no SL" and deleted the others' SLs). The ladder follows it: the others get the level in `trail_step` steps (no Discord line for small steps) and that trade is never pulled back. Switching a stop to trailing made it vanish for a moment and the ladder deleted the SL of all the others; now an SL counts as deleted only after it stays gone `sl_delete_grace` (3 s), and the ladder doesn't touch that trade meanwhile.
- `auto_sl` (default 10): a trade or pending order opened without an SL gets one this many dollars from entry (deleting it follows `sync_sl_delete`; a moved pending order keeps the distance).
- Optional SL move after TP1 (`be_after_tp1`). `be_to="two_step"` (default): TP1 hit → SL to entry + `be_offset`; price gets `lock_tp1_at` of the way to TP2 (0.5 = halfway, 1 = TP2) or TP2 hits → SL to TP1. The price comes from the positions' PnL in the stream (~2s). `be_to="tp1"`: SL to TP1 at once. `be_to="entry"`: entry + `be_offset` only. `runner_keep_be=True` (default): when the rest move to TP1, the runner (last trade, no TP) keeps its SL at entry + `be_offset`, so one trade rides the whole move at zero risk; a manual SL change still goes to all trades. `be_to="steps"`: a step ladder for all trades, runner included - every `step_every` levels reached the SL goes up one step (`step_every=1`: TP1 → entry + `be_offset`, TP2 → TP1, TP3 → TP2…; `step_every=1, step_start=2`: nothing at TP1, TP2 → entry + `be_offset`, TP3 → TP2, TP4 → TP3…; `2`: TP2 → entry + `be_offset`, TP4 → TP2…); past the last TP the runner keeps climbing by the price. The 🔒 button opens a private menu with all the modes (off / two steps / steps every TP / entry at TP2 then every TP / steps every 2 TPs / TP1 / entry), the current one preselected.
- A ladder keeps the SL settings it opened with (`GROUP_KEYS`: SL mode, `be_offset`, `lock_tp1_at`, `runner_keep_be`; `tp_step` as before): changing them or loading a template applies to the next trades. A pending ladder remembers its TP1 (moves with the order), so a fill with slippage still steps from the real TP1.
- 📰 News block (last message in #ladder, `settings.json` → `news`): pick an account that a ladder runs on, ⚙️ news time (Israel) / minutes to cancel, levels `distance:TP step` (default `10:1.5`: one level 10$ away, up to 20 trades - a second level 15$ away did worse than the same ounces at 10$), trades per level / SL / slippage, max risk % of the balance, SL mode 1-8, runner. The direction menu under the account picks both sides / buy only / sell only (one side gets the whole risk budget, so each trade is about twice the size). 🔍 preview and 🚀 launch read the balance, free margin and leverage from TradeLocker: trades per level and lot are sized so that the worst case (on every side one whole level fills and stops out, SL + slippage) stays within the risk, and one level fits 80% of the free margin. Launch places stop orders at price ± distance, each level a pending ladder group (own TPs, SL, the news SL mode in the group's `cfg`) run by that account's ladder manager; whatever has not filled by news time + minutes is cancelled (`expire_at`). 🗑 cancels all unfilled news orders. Orders go in parallel with retries on 429 (about 10 s per 12 orders) - launch a few minutes before the release. Protections (after 10/11 15:30, when the orders went out during the spike): with a news time set, launch is refused less than 30 s before it and no order is sent in the last 5 s; a level the market already passed is left out (a stop there fills at once, far away); a news stop that fills more than the slippage setting past its level counts its SL steps from the real fill (TP1 = fill + step, the TPs already passed don't count) and gets its SL at fill ± SL.
- Templates (📋 in the panel, shared by all ladders, `settings.json` → `templates`): ➕ opens a window with the current settings as text, one `label: value` per line (trades, TP step, runner, runner at entry, auto SL, BE offset, TP1 lock, SL mode number from the list in the window); give it a name and save. Picking a template from the list loads all of it; ✏️ edit / 🗑 delete. The panel shows which template the settings match.
- 📡 UK block (after the news block, `settings.json` → `uk`, `uk_reader.py`): copies the UK PRO TRADER Telegram signals
  into a ladder on the chosen account (one that a ladder runs on). The reader (Telethon, a separate Telegram account:
  `TG_API_ID TG_API_HASH TG_SESSION`, channel `UK_CHANNEL_ID`) enters on his short "GOLD SELL 4123" message - the full
  one comes ~70 s later and a 2-minute delay costs about a third of the edge - with `copies` × `lot` market trades, TP
  every `tp_step` (default the "UK סבלנות" ladder: 5 × 0.01, TP 3$, runner, nothing at TP1, entry at TP2, then a step
  every TP) and SL `sl` (11$); when his full message comes, the SL moves to his distance (4-25$; his typos are ignored,
  the short message's side and price win). Skipped: off, more than `max_delay` s after his message, price more than
  `max_gap` $ from his, `max_open` UK ladders already open; fewer trades when the ladder would risk more than
  `risk_pct` of the balance (under 2 = not opened). Live accounts ask first; 🧪 opens a test buy on a demo. The block
  lists the last signals and what was done with each. Off by default. Never run the same Telegram session on the Mac
  and the server together (Telegram drops it).
- Pending limit/stop orders are laddered too; moving or cancelling yours moves or cancels the copies.
- Trades of other bots (any strategyId) are left alone. Copies are tagged `LAD-<parent position>`.

Live data comes from the TradeLocker **Streams API** (developer key), orders go through REST.

## Files

| File | What |
|---|---|
| `ladder_manager.py` | the engine (stream mirror, ladder, SL sync, BE). Also a CLI: `./run_local.sh --active --mode duplicate --tp-step 5 ...` |
| `bot.py` | what the server runs: one engine per ladder (each on its own account) + Discord control panels |
| `run_bot_local.sh` | the server setup on this Mac, secrets from the Keychain |

## Discord

- `#ladder`: a pinned header on top listing the ladders ("משכפלים") with ➕ add / 🗑 delete, and under it one panel
  per ladder (on/off, account picker, split/duplicate, BE, runner, SL-delete, settings incl. the per-account cap in
  ounces). Each ladder has its own account, on/off and settings; an account used by one ladder is not offered to another. Only `ALLOWED_USER_ID` can press. No other messages: startup, errors and what a button did
  show as the panel's "last update" line, and each press gets a private confirmation that disappears.
- `#ladder-log` (muted): every ladder / SL sync / BE / close message, through a webhook, tagged with the ladder and account.
- "Off" stops laddering new trades only; open groups keep their SL synced.

## Run it once

Two managers on one account ladder every trade twice. A lock file stops a second copy on the same machine, but not
the server and this Mac together: stop the local copy before the server one starts (and the other way round).

## Server (Dokploy, project `trading`, app `ladder`)

Dockerfile build, auto-deploy on push to `main`, volume `ladder-data` → `/data` (settings + per-account state).
Env: `TL_ENV TL_LIVE_ENV TL_SERVER TL_EMAIL TL_PASSWORD TL_DEV_KEY LADDER_DISCORD_TOKEN CONTROL_CHANNEL_ID ALLOWED_USER_ID
DISCORD_WEBHOOK DISCORD_WEBHOOK_ALERT ACCOUNT_NOTES`. Secrets are in the Keychain / Bitwarden (`tradelocker-*`,
`ladder-discord-token`, `discord-webhook-ladder*`, `tg-api-id` / `tg-api-hash` / `tg-session` for the UK block).

Accounts: demo ones by id ("590661"), live ones as "live:<id>" (same login on rba-live; switching to live always asks first).
Since 2026-12-02 the MetaCopier master is demo 596144 (EightCapDemo → Atrade + Colmex live): everything opened there is real money. Demos 595458 and 590661 are not copied (check the #copier panel before testing).
