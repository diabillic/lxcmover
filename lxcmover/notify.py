"""Notifications: Discord embeds or Apprise markdown (see notice.py)."""

from __future__ import annotations

import logging
import time

from .bus import push_alert
from .findings import Finding
from .notice import ICON, Message, Outbox, Section, digest
from .state import State

log = logging.getLogger(__name__)

AUTHOR = "LXC Mover"
FOREVER_HOURS = 24 * 365 * 10


class Notifier:
    def __init__(self, urls: list[str], renotify_hours: int, state: State, bot_url: str = "", bot_token: str = "",
                 footer: str = ""):
        self.renotify_hours = renotify_hours
        self.state = state
        self.bot_url, self.bot_token = bot_url, bot_token
        self.outbox = Outbox(urls)
        self.footer = footer

    def send(self, findings: list[Finding], complete: bool = True) -> None:
        """One digest: new items, reminders every renotify_hours, and items that cleared."""
        with self.state.lock:
            notified = self.state["notified"]
            now = time.time()
            current = {f.key for f in findings} if complete else set(notified) | {f.key for f in findings}

            due = []
            for f in findings:
                prev = notified.get(f.key)
                hours = FOREVER_HOURS if f.once else self.renotify_hours
                if prev is None or now - prev["ts"] >= hours * 3600:
                    due.append(f)

            cleared = [v["summary"] for k, v in notified.items()
                       if k not in current and not v.get("once") and v.get("severity") in ("warning", "error")]
            for k in [k for k in notified if k not in current]:
                del notified[k]

            if not due and not cleared:
                return
            msg = digest(AUTHOR, due, cleared, footer=self.footer)
            if not self._deliver(msg, due):
                return
            for f in due:
                notified[f.key] = {"ts": now, "summary": f.summary, "severity": f.severity, "once": f.once}

    def report(self, title: str, lines: list[str], level: str | None = None) -> bool:
        """A one-off operational alert (failover, failback, leader promotion, error)."""
        if level is None:
            level = ("error" if any(line.startswith("❌") for line in lines) else
                     "warning" if any("⚠️" in line for line in lines) else "ok")
        sections = [Section("", [line], bullets=False) for line in lines]
        return self._deliver(Message(f"{ICON.get(level, 'ℹ️')} {title}", level, sections, AUTHOR, self.footer), [])

    def _deliver(self, msg: Message, findings: list[Finding]) -> bool:
        body = msg.markdown()
        log.info("%s\n%s", msg.title, body)
        if self.bot_url and push_alert(self.bot_url, self.bot_token, "lxcmover", msg.title, body, findings, None):
            return True
        return self.outbox.send(msg)
