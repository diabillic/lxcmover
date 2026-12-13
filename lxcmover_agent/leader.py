"""Active/standby leader election between two lxcmover-agent instances.

- Primary is active whenever the Proxmox cluster is quorate.
- Standby probes PEER_URL each cycle and promotes to active ONLY when the peer has been
  continuously unreachable or non-200 for >= PEER_DOWN_SECONDS AND the cluster is quorate.
- Standby immediately yields back to standby as soon as the peer answers HTTP 200 again.
"""

from __future__ import annotations

import logging
import time
import urllib.parse
from typing import Callable

import requests

log = logging.getLogger(__name__)


def _health_url(peer_url: str) -> str:
    raw = peer_url.strip()
    if not raw:
        return ""
    parts = urllib.parse.urlsplit(raw)
    if parts.path in ("", "/"):
        parts = parts._replace(path="/health")
        return urllib.parse.urlunsplit(parts)
    return raw


class Leader:
    def __init__(
        self,
        role: str = "primary",
        peer_url: str = "",
        peer_down_seconds: int = 120,
        clock: Callable[[], float] = time.time,
        http_get: Callable[..., requests.Response] = requests.get,
    ):
        role = role.strip().lower()
        if role not in ("primary", "standby"):
            raise ValueError(f"role must be 'primary' or 'standby', not {role!r}")
        self.role = role
        self.peer_url = _health_url(peer_url)
        self.peer_down_seconds = max(1, int(peer_down_seconds))
        self.clock = clock
        self.http_get = http_get
        self.active: bool = False
        self.peer_ok: bool | None = None
        self.peer_active: bool | None = None
        self.peer_down_since: float | None = None

    def _probe_peer_details(self) -> tuple[bool | None, bool | None]:
        """Probe peer /health. Returns (peer_ok, peer_active)."""
        if not self.peer_url:
            return None, None
        try:
            resp = self.http_get(self.peer_url, timeout=5)
            if resp.status_code != 200:
                return False, None
            peer_active: bool | None = None
            try:
                data = resp.json() if hasattr(resp, "json") else None
                if isinstance(data, dict) and "active" in data:
                    peer_active = bool(data["active"])
            except Exception:
                peer_active = None
            return True, peer_active
        except Exception as exc:
            log.debug("Peer probe %s failed: %s", self.peer_url, exc)
            return False, None

    def probe_peer(self) -> bool | None:
        """Probe peer /health endpoint. Returns True on HTTP 200, False on failure, None if unconfigured."""
        ok, _ = self._probe_peer_details()
        return ok

    def update(self, quorate: bool) -> bool:
        """Recompute leadership for the current cycle; returns True iff this instance should act."""
        now = self.clock()
        self.peer_ok, self.peer_active = self._probe_peer_details()

        if self.role == "primary":
            if self.peer_ok is False:
                if self.peer_down_since is None:
                    self.peer_down_since = now
            elif self.peer_ok is True:
                self.peer_down_since = None
            if not quorate:
                self.active = False
            elif self.peer_ok is True and self.peer_active is True:
                # Standby is still finishing its active cycle; defer until it sees our HTTP 200 and yields.
                log.info("Standby peer %s still reports active=true; deferring primary activation", self.peer_url)
                self.active = False
            else:
                self.active = True
            return self.active

        # Standby role
        if not self.peer_url:
            # Never promote blindly without a peer URL to verify primary health.
            self.active = False
            return False

        if self.peer_ok:
            if self.active:
                log.info("Primary peer %s recovered (HTTP 200); yielding back to standby", self.peer_url)
            self.peer_down_since = None
            self.active = False
            return False

        # Peer unreachable or non-200
        if self.peer_down_since is None:
            self.peer_down_since = now
        down_for = now - self.peer_down_since
        if quorate and down_for >= self.peer_down_seconds:
            if not self.active:
                log.warning("Primary peer %s down for %.0fs (>= %ds) and cluster quorate; promoting standby to active",
                            self.peer_url, down_for, self.peer_down_seconds)
            self.active = True
        else:
            self.active = False
        return self.active

    def status(self) -> dict:
        down_for = 0
        if self.peer_down_since is not None:
            down_for = max(0, int(self.clock() - self.peer_down_since))
        return {
            "role": self.role,
            "active": self.active,
            "peer_ok": self.peer_ok,
            "peer_active": self.peer_active,
            "peer_down_seconds": down_for,
        }
