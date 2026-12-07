"""
UK channel reader: listens to the UK PRO TRADER Telegram channel with a user session (Telethon) and hands the bot two
kinds of events (called on the reader's own thread):

- on_open(sig): the short message "GOLD SELL 4123" (usually wrapped in emojis) - the moment to enter. It comes about
  70 s before the full message, and the backtest loses a third of the edge with a 2-minute delay, so the bot enters
  on it with the default SL. A full message with no short one before it (15 min) is an entry too.
- on_sl(sig): the full message "XAUUSD SELL 4123/4128 SL 4134 TP ..." - his SL, as a distance from his price.

sig = dict(id, at (aware UTC datetime of the message), side "buy"/"sell", px, sl, dist).

Env: TG_API_ID, TG_API_HASH, TG_SESSION (a Telethon StringSession of a separate Telegram account that joined the
channel), UK_CHANNEL_ID (default the UK channel). Never run the same session on two machines at once
(Telegram drops it: AUTH_KEY_DUPLICATED) - stop the local bot while the server runs.
"""
import asyncio
import logging
import os
import re
import threading
import time

log = logging.getLogger("ladder.uk")

UK_CHANNEL = int(os.environ.get("UK_CHANNEL_ID", "-1001991627255"))
SHORT = re.compile(r"GOLD\s+(BUY|SELL)\s+(\d{3,5}(?:\.\d+)?)")
FULL = re.compile(r"XAUUSD\s+(BUY|SELL)\s+(\d{3,5}(?:\.\d+)?)")
SL = re.compile(r"SL\D{0,8}(\d{3,5}(?:\.\d+)?)")
MIN_DIST, MAX_DIST = 4.0, 25.0     # his SL is 9-15$ from his price; anything outside this is a typo


def parse(text):
    """("open", side, px) for the short signal, ("full", side, px, sl) for the full one, else None."""
    up = (text or "").upper()
    m = SHORT.search(up)
    if m and len(re.sub(r"[^A-Z0-9.]", "", up)) <= 22:
        return ("open", "buy" if m.group(1) == "BUY" else "sell", float(m.group(2)))
    m, s = FULL.search(up), SL.search(up)
    if m and s:
        return ("full", "buy" if m.group(1) == "BUY" else "sell", float(m.group(2)), float(s.group(1)))
    return None


class UKReader(threading.Thread):
    def __init__(self, on_open, on_sl, on_status):
        super().__init__(daemon=True, name="uk-reader")
        self.on_open, self.on_sl, self.on_status = on_open, on_sl, on_status
        self.last_open = None       # the last short signal (to pair its full message)
        self.status = "לא מחובר"

    @staticmethod
    def configured():
        return all(os.environ.get(k) for k in ("TG_API_ID", "TG_API_HASH", "TG_SESSION"))

    def _set_status(self, text):
        self.status = f"{text} · {time.strftime('%H:%M:%S')}"
        try:
            self.on_status(self.status)
        except Exception:
            log.exception("status callback failed")

    def handle(self, msg_id, at, text):
        p = parse(text)
        if not p:
            return
        if p[0] == "open":
            if self.last_open and self.last_open["px"] == p[2] and self.last_open["side"] == p[1] \
                    and (at - self.last_open["at"]).total_seconds() < 600:
                return      # the same signal again (a repost)
            sig = dict(id=msg_id, at=at, side=p[1], px=p[2], sl=None, dist=None)
            self.last_open = sig
            log.info(f"UK open signal {sig}")
            self.on_open(dict(sig))
            return
        _, side, px, sl = p
        last = self.last_open
        if last and (at - last["at"]).total_seconds() < 900:
            # the full message of the last short signal. His typos happen here (02/11 "BUY 3903 SL 3989" for 3889,
            # 16/11 "SELL 3974/3881" for 3874): the short signal's side and price win; an SL on the wrong side of
            # it or not 4-25$ away is ignored and the default SL stays
            if last.get("sl") is not None:
                return      # already paired (an edit / repost)
            sign = 1 if last["side"] == "buy" else -1
            dist = round((last["px"] - sl) * sign, 2)
            if not MIN_DIST <= dist <= MAX_DIST:
                log.info(f"UK full message for {last['id']}: SL {sl} looks wrong ({dist}$ from {last['px']}) - ignored")
                last["sl"] = sl
                return
            last.update(sl=sl, dist=dist)
            log.info(f"UK full message for {last['id']}: SL {sl} ({dist}$)")
            self.on_sl(dict(last))
            return
        sign = 1 if side == "buy" else -1
        dist = round((px - sl) * sign, 2)
        if not MIN_DIST <= dist <= MAX_DIST:
            log.info(f"UK full message without a short one, SL {sl} {dist}$ from {px} looks wrong - not traded")
            return
        sig = dict(id=msg_id, at=at, side=side, px=px, sl=sl, dist=dist)
        self.last_open = sig
        log.info(f"UK full message without a short one - entry {sig}")
        self.on_open(dict(sig))

    def run(self):
        while True:
            try:
                asyncio.run(self._main())
            except Exception as exc:
                log.exception("UK reader crashed")
                self._set_status(f"⚠️ נפל: {str(exc)[:120]} - מתחבר שוב בעוד 30 שניות")
            time.sleep(30)

    async def _main(self):
        from telethon import TelegramClient, events
        from telethon.sessions import StringSession
        client = TelegramClient(StringSession(os.environ["TG_SESSION"]), int(os.environ["TG_API_ID"]),
                                os.environ["TG_API_HASH"])
        await client.connect()
        if not await client.is_user_authorized():
            self._set_status("⚠️ הסשן של טלגרם לא מחובר (צריך להתחבר מחדש)")
            await client.disconnect()
            await asyncio.sleep(3600)
            return

        @client.on(events.NewMessage(chats=UK_CHANNEL))
        async def _new(event):
            try:
                self.handle(event.message.id, event.message.date, event.raw_text)
            except Exception:
                log.exception("UK message handling failed")

        title = getattr(await client.get_entity(UK_CHANNEL), "title", str(UK_CHANNEL))
        self._set_status(f"🟢 מאזין ל-{title}")
        await client.run_until_disconnected()
        self._set_status("⚠️ הקשר לטלגרם נותק - מתחבר שוב")
