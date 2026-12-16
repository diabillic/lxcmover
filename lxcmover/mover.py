"""Failover and state-synced failback engine for Proxmox LXCs.

- Strict quorum guard: zero actions when the cluster is not quorate.
- Leader election guard: standby takes zero actions unless promoted.
- Reboot-lock aware: active /etc/pve/janitor-reboot.lock suppresses offline timers so planned
  patchers-anonymous reboots never trigger failover.
- Failover after DOWN_MINUTES: restores newest PBS backup into failover VMID (origin + 500) on
  the least-loaded surviving online node, verifies HTTP health, and alerts #agents.
- Failback on origin node recovery: discovers failover LXCs directly from cluster inventory tags
  (failover;origin-<vmid>;origin-<node>), stops failover LXC first to free MAC/IP, exports state,
  waits for origin LXC to boot, imports state, verifies HTTP health, and ONLY purges the failover
  LXC if the original is healthy.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from typing import Callable

import requests

from . import health
from .bus import Runtime
from .config import Config
from .findings import Finding
from .leader import Leader
from .notify import Notifier
from .pve import Cluster, RemoteError
from .state import State

log = logging.getLogger(__name__)

ORIGIN_MIN = 200
ORIGIN_MAX = 299
FAILOVER_MIN = 700
FAILOVER_MAX = 799
FAILOVER_OFFSET = 500
FAILBACK_COOLDOWN_SECONDS = 900  # 15 min before automatically retrying a failed failback


def parse_tags(raw) -> list[str]:
    if not raw:
        return []
    return [t.strip() for t in re.split(r"[;,\s]+", str(raw)) if t.strip()]


def health_url_for(name: str, ip: str) -> str:
    """Return the HTTP health check URL for a known agent/app LXC."""
    key = (name or "").strip().lower()
    if key == "uptime-kuma":
        return f"http://{ip}:3001/api/entry-page"
    if key == "unifi-mcp":
        return f"http://{ip}:3000/healthz"
    if key == "master-button-pusher":
        return f"http://{ip}:8782/health"
    return f"http://{ip}:8765/health"


def discover_failovers(guests: list[dict]) -> list[dict]:
    """Discover active failover LXCs directly from cluster inventory tags.

    Expected tags: failover;origin-<origin_vmid>;origin-<origin_node>
    """
    by_vmid = {str(g.get("vmid")): g for g in guests}
    found: list[dict] = []
    for g in guests:
        if g.get("type") != "lxc" or g.get("template"):
            continue
        tags = parse_tags(g.get("tags"))
        lower = [t.lower() for t in tags]
        if "failover" not in lower:
            continue
        fvmid = str(g.get("vmid") or "")
        if not fvmid.isdigit():
            continue
        fnum = int(fvmid)
        if not (FAILOVER_MIN <= fnum <= FAILOVER_MAX):
            continue
        expected_origin = str(fnum - FAILOVER_OFFSET)
        origin_vmid = ""
        origin_node = ""
        origin_tags = [t[len("origin-"):] for t in tags if t.lower().startswith("origin-") and len(t) > 7]
        for val in origin_tags:
            if val == expected_origin and not origin_vmid:
                origin_vmid = val
        for val in origin_tags:
            if val == origin_vmid:
                continue
            if not origin_vmid and val.isdigit():
                origin_vmid = val
            elif not origin_node:
                origin_node = val
        if not origin_vmid or not origin_node or not origin_vmid.isdigit():
            continue
        onum = int(origin_vmid)
        if not (ORIGIN_MIN <= onum <= ORIGIN_MAX) or fnum != onum + FAILOVER_OFFSET:
            continue
        origin_guest = by_vmid.get(origin_vmid) or {}
        name = str(origin_guest.get("name") or g.get("name") or f"ct-{origin_vmid}").strip()
        found.append({
            "failover_vmid": fvmid,
            "failover_node": str(g.get("node") or ""),
            "origin_vmid": origin_vmid,
            "origin_node": origin_node,
            "name": name,
            "status": str(g.get("status") or ""),
        })
    found.sort(key=lambda item: int(item["failover_vmid"]))
    return found


class Mover:
    def __init__(
        self,
        cluster: Cluster,
        cfg: Config,
        leader: Leader,
        notifier: Notifier,
        state: State,
        runtime: Runtime | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        http_get: Callable[..., requests.Response] = requests.get,
    ):
        self.cluster = cluster
        self.cfg = cfg
        self.leader = leader
        self.notifier = notifier
        self.state = state
        self.runtime = runtime
        self.clock = clock
        self.sleep = sleep
        self.http_get = http_get
        self._lock = threading.Lock()
        self.latest_status: dict = {}

    def _beat(self) -> None:
        health.beat("mover", max(120, self.cfg.poll_seconds * 4))

    def verify_health(self, name: str, ip: str, timeout_seconds: int | None = None, interval: float = 3.0) -> bool:
        """Poll the guest's HTTP health endpoint until HTTP 2xx or timeout."""
        if not ip:
            return False
        url = health_url_for(name, ip)
        timeout_seconds = self.cfg.health_check_timeout if timeout_seconds is None else timeout_seconds
        deadline = self.clock() + timeout_seconds
        while True:
            self._beat()
            try:
                resp = self.http_get(url, timeout=5)
                if 200 <= resp.status_code < 300:
                    return True
            except Exception as exc:
                log.debug("Health check %s failed: %s", url, exc)
            if self.clock() >= deadline:
                return False
            self.sleep(interval)

    def pick_target_node(
        self,
        nodes: list[dict],
        guests: list[dict],
        offline: list[str],
        exclude_nodes: set[str] = frozenset(),
        extra_counts: dict[str, int] | None = None,
    ) -> str | None:
        """Choose the surviving online node with lowest (running_guest_count, mem_used_ratio)."""
        extra = extra_counts or {}
        offline_set = set(offline)
        candidates: list[tuple[int, float, str]] = []
        for n in nodes:
            name = str(n.get("node") or "")
            if not name or name not in self.cfg.nodes:
                continue
            if n.get("status") != "online" or name in offline_set or name in exclude_nodes:
                continue
            running = sum(1 for g in guests if g.get("node") == name and g.get("status") == "running") + extra.get(name, 0)
            maxmem = n.get("maxmem") or 0
            mem_ratio = (n.get("mem") or 0) / maxmem if maxmem > 0 else 1.0
            candidates.append((running, mem_ratio, name))
        if not candidates:
            return None
        candidates.sort()
        return candidates[0][2]

    def eligible_guests(self, offline_node: str, guests: list[dict]) -> list[dict]:
        """Find eligible agent/app LXCs on offline_node that do not already have a failover LXC."""
        existing_vmids = {str(g.get("vmid")) for g in guests}
        excluded = set(self.cfg.excluded_vmids)
        wanted_tags = {t.lower() for t in self.cfg.failover_tags}
        eligible: list[dict] = []
        for g in guests:
            if g.get("type") != "lxc" or g.get("template") or g.get("node") != offline_node:
                continue
            vmid = str(g.get("vmid") or "")
            if not vmid.isdigit() or vmid in excluded:
                continue
            onum = int(vmid)
            if not (ORIGIN_MIN <= onum <= ORIGIN_MAX):
                continue
            fvmid = onum + FAILOVER_OFFSET
            if not (FAILOVER_MIN <= fvmid <= FAILOVER_MAX):
                continue
            if str(fvmid) in existing_vmids:
                continue
            tags = {t.lower() for t in parse_tags(g.get("tags"))}
            if "failover" in tags:
                continue
            if not (tags & wanted_tags):
                continue
            eligible.append(g)
        eligible.sort(key=lambda g: int(g["vmid"]))
        return eligible

    def _failover_one(self, guest: dict, target_node: str) -> dict:
        origin_vmid = str(guest["vmid"])
        origin_node = str(guest["node"])
        name = str(guest.get("name") or f"ct-{origin_vmid}").strip()
        failover_vmid = str(int(origin_vmid) + FAILOVER_OFFSET)

        backups_res = self.cluster.call(target_node, "list-backups", origin_vmid, self.cfg.backup_storage, timeout=120)
        backups = backups_res.get("backups") or []
        if not backups:
            msg = f"❌ Failover failed for **{name}** (CT {origin_vmid} from {origin_node}): no backups found on `{self.cfg.backup_storage}`"
            self.notifier.report(f"Failover failed: {name}", [msg], level="error")
            return {"ok": False, "origin_vmid": origin_vmid, "failover_vmid": failover_vmid, "error": "no backups found"}

        volid = backups[0]["volid"]
        restore_res = self.cluster.call(
            target_node,
            "restore-failover",
            failover_vmid,
            origin_vmid,
            origin_node,
            volid,
            self.cfg.restore_storage,
            timeout=600,
        )
        ip = str(restore_res.get("ip") or "")
        healthy = bool(ip) and self.verify_health(name, ip)

        with self.state.lock:
            self.state["failovers"][origin_vmid] = {
                "failover_vmid": failover_vmid,
                "failover_node": target_node,
                "origin_node": origin_node,
                "name": name,
                "ip": ip,
                "volid": volid,
                "healthy": healthy,
                "at": self.clock(),
            }
            self.state["failback_cooldown"].pop(origin_vmid, None)
        self.state.save()

        if healthy:
            self.notifier.report(
                f"Failover started: {name}",
                [
                    f"✅ Restored **{name}** (CT {origin_vmid} on `{origin_node}` → CT {failover_vmid} on `{target_node}`)",
                    f"Backup: `{volid}` · IP: `{ip}` · Health check passed (`{health_url_for(name, ip)}`)",
                ],
                level="warning",
            )
        else:
            self.notifier.report(
                f"Failover started (health check failed): {name}",
                [
                    f"⚠️ Restored **{name}** (CT {origin_vmid} on `{origin_node}` → CT {failover_vmid} on `{target_node}`), "
                    f"but HTTP health check failed (IP: `{ip or 'none'}`).",
                    f"Backup: `{volid}`",
                ],
                level="error",
            )

        return {
            "ok": True,
            "name": name,
            "origin_vmid": origin_vmid,
            "origin_node": origin_node,
            "failover_vmid": failover_vmid,
            "failover_node": target_node,
            "volid": volid,
            "ip": ip,
            "healthy": healthy,
        }

    def _wait_origin_running(self, origin_node: str, origin_vmid: str) -> tuple[bool, str]:
        """Wait up to failback_boot_timeout seconds for origin_vmid to be running and have an IP."""
        deadline = self.clock() + self.cfg.failback_boot_timeout
        last_ip = ""
        running = False
        while True:
            self._beat()
            try:
                st = self.cluster.call(origin_node, "guest-status", origin_vmid, timeout=30)
                running = bool(st.get("running"))
                last_ip = str(st.get("ip") or "")
                if running and last_ip:
                    return True, last_ip
            except RemoteError as exc:
                log.debug("Waiting for CT %s on %s: %s", origin_vmid, origin_node, exc)
            if self.clock() >= deadline:
                return running, last_ip
            self.sleep(5)

    def _failback_one(self, failover: dict, already_stopped: bool = False) -> dict:
        failover_vmid = failover["failover_vmid"]
        failover_node = failover["failover_node"]
        origin_vmid = failover["origin_vmid"]
        origin_node = failover["origin_node"]
        name = failover["name"]
        agent_name = name.lower()

        # 1. Stop failover LXC first to release MAC/IP before/during origin's boot delay.
        if not already_stopped:
            self._beat()
            self.cluster.call(failover_node, "stop-failover", failover_vmid, timeout=120)

        # 2. Export state from stopped failover LXC.
        self._beat()
        exp = self.cluster.call(failover_node, "export-state", failover_vmid, agent_name, timeout=180)
        has_state = bool(exp.get("has_state"))
        tar_gz_b64 = str(exp.get("tar_gz_b64") or "")

        # 3. Wait up to 180s for original LXC to boot on origin_node and obtain an IP.
        running, origin_ip = self._wait_origin_running(origin_node, origin_vmid)
        if not running or not origin_ip:
            with self.state.lock:
                self.state["failback_cooldown"][origin_vmid] = self.clock()
            self.state.save()
            self.notifier.report(
                f"Failback stalled: {name}",
                [
                    f"❌ Origin **{name}** (CT {origin_vmid} on `{origin_node}`) did not come up with an IP within "
                    f"{self.cfg.failback_boot_timeout}s (running={running}, ip={origin_ip or 'none'}).",
                    f"Failover CT {failover_vmid} on `{failover_node}` was stopped and **NOT destroyed** for safety.",
                ],
                level="error",
            )
            return {
                "ok": False,
                "name": name,
                "origin_vmid": origin_vmid,
                "failover_vmid": failover_vmid,
                "destroyed": False,
                "error": "origin did not start with an IP in time",
            }

        # 4. Import state if any was exported.
        imported_files = 0
        if has_state and tar_gz_b64:
            imp = self.cluster.call(
                origin_node,
                "import-state",
                origin_vmid,
                agent_name,
                timeout=180,
                stdin_data=tar_gz_b64,
            )
            imported_files = int(imp.get("files") or 0)

        # 5. Verify HTTP health on original LXC before destroying failover LXC!
        healthy = self.verify_health(name, origin_ip)
        if not healthy:
            with self.state.lock:
                self.state["failback_cooldown"][origin_vmid] = self.clock()
            self.state.save()
            self.notifier.report(
                f"Failback health check failed: {name}",
                [
                    f"❌ Origin **{name}** (CT {origin_vmid} on `{origin_node}`, IP `{origin_ip}`) failed HTTP health check "
                    f"(`{health_url_for(name, origin_ip)}`).",
                    f"Failover CT {failover_vmid} on `{failover_node}` is kept **stopped (not destroyed)**.",
                ],
                level="error",
            )
            return {
                "ok": False,
                "name": name,
                "origin_vmid": origin_vmid,
                "failover_vmid": failover_vmid,
                "origin_ip": origin_ip,
                "state_imported": has_state,
                "files": imported_files,
                "healthy": False,
                "destroyed": False,
                "error": "origin health check failed",
            }

        # 6. Original is healthy: purge failover LXC and notify!
        self.cluster.call(failover_node, "destroy-failover", failover_vmid, timeout=120)
        with self.state.lock:
            self.state["failovers"].pop(origin_vmid, None)
            self.state["failback_cooldown"].pop(origin_vmid, None)
        self.state.save()

        state_note = f"Synced {imported_files} state file(s)" if has_state else "No state directory to sync"
        self.notifier.report(
            f"Failback complete: {name}",
            [
                f"✅ **{name}** returned to CT {origin_vmid} on `{origin_node}` (IP `{origin_ip}`), healthy.",
                f"{state_note}; purged failover CT {failover_vmid} on `{failover_node}`.",
            ],
            level="ok",
        )
        return {
            "ok": True,
            "name": name,
            "origin_vmid": origin_vmid,
            "origin_node": origin_node,
            "failover_vmid": failover_vmid,
            "failover_node": failover_node,
            "origin_ip": origin_ip,
            "state_imported": has_state,
            "files": imported_files,
            "healthy": True,
            "destroyed": True,
        }

    def run_once(self) -> dict:
        """Execute one cluster check + failover/failback pass."""
        with self._lock:
            status = self.cluster.cluster_status()
            self.latest_status = status
            quorate = bool(status.get("quorate"))
            active = self.leader.update(quorate)

            if not quorate:
                log.warning("Cluster is NOT quorate; taking zero actions")
                self._record_runtime(status, active)
                return {"quorate": False, "active": active, "failovers": [], "failbacks": []}

            if not active:
                log.debug("Standby instance; taking zero actions (peer_ok=%s)", self.leader.peer_ok)
                self._record_runtime(status, active)
                return {"quorate": True, "active": False, "failovers": [], "failbacks": []}

            now = self.clock()
            nodes = status.get("nodes") or []
            guests = status.get("guests") or []
            offline = list(status.get("offline") or [])
            offline_set = set(offline)
            online_nodes = {str(n.get("node")) for n in nodes if n.get("status") == "online"} - offline_set
            reboot_lock = status.get("reboot_lock") or {}
            lock_active = bool(reboot_lock.get("active"))
            lock_node = str(reboot_lock.get("node") or "")

            # Track offline timers in state.json
            changed = False
            with self.state.lock:
                offline_since = self.state["offline_since"]
                for node in list(offline_since):
                    if node not in offline_set:
                        del offline_since[node]
                        changed = True
                for node in offline:
                    if lock_active and (not lock_node or lock_node == node):
                        if node in offline_since:
                            del offline_since[node]
                            changed = True
                        log.info("Suppressing offline timer for %s due to active reboot lock", node)
                        continue
                    if node not in offline_since:
                        offline_since[node] = now
                        changed = True
            if changed:
                self.state.save()

            failover_results: list[dict] = []
            extra_counts: dict[str, int] = {}
            down_seconds = self.cfg.down_minutes * 60
            for node in offline:
                if lock_active and (not lock_node or lock_node == node):
                    continue
                since = self.state["offline_since"].get(node)
                if since is None or now - since < down_seconds:
                    continue
                for guest in self.eligible_guests(node, guests):
                    self._beat()
                    target = self.pick_target_node(nodes, guests, offline, exclude_nodes={node}, extra_counts=extra_counts)
                    if not target:
                        log.error("No surviving online node available to fail over CT %s from %s", guest["vmid"], node)
                        continue
                    try:
                        res = self._failover_one(guest, target)
                        failover_results.append(res)
                        if res.get("ok"):
                            extra_counts[target] = extra_counts.get(target, 0) + 1
                    except RemoteError as exc:
                        log.error("Failover failed for CT %s: %s", guest["vmid"], exc)
                        self.notifier.report(
                            f"Failover error: {guest.get('name') or guest['vmid']}",
                            [f"❌ Failover error for CT {guest['vmid']}: {exc}"],
                            level="error",
                        )

            # Failback: two-phase across all due failovers on recovered nodes.
            # Phase 1 stops ALL due failover LXCs immediately so every duplicate MAC/IP is released
            # before origins finish booting; Phase 2 exports state, waits for origin, imports, verifies, and purges.
            due_failbacks: list[dict] = []
            for fo in discover_failovers(guests):
                origin_node = fo["origin_node"]
                origin_vmid = fo["origin_vmid"]
                if origin_node not in online_nodes:
                    continue
                if lock_active and lock_node == origin_node:
                    log.info("Deferring failback of CT %s while reboot lock active on %s", origin_vmid, origin_node)
                    continue
                last_fail = self.state["failback_cooldown"].get(origin_vmid)
                if last_fail is not None and now - last_fail < FAILBACK_COOLDOWN_SECONDS:
                    continue
                due_failbacks.append(fo)

            stopped_failbacks: list[dict] = []
            for fo in due_failbacks:
                self._beat()
                try:
                    self.cluster.call(fo["failover_node"], "stop-failover", fo["failover_vmid"], timeout=120)
                    stopped_failbacks.append(fo)
                except RemoteError as exc:
                    log.error("Failback stop-failover failed for CT %s: %s", fo["origin_vmid"], exc)
                    with self.state.lock:
                        self.state["failback_cooldown"][fo["origin_vmid"]] = now
                    self.state.save()
                    self.notifier.report(
                        f"Failback error: {fo['name']}",
                        [
                            f"❌ Could not stop failover CT {fo['failover_vmid']} for **{fo['name']}**: {exc}",
                            f"Failover CT {fo['failover_vmid']} was NOT destroyed.",
                        ],
                        level="error",
                    )

            failback_results: list[dict] = []
            for fo in stopped_failbacks:
                self._beat()
                origin_vmid = fo["origin_vmid"]
                try:
                    failback_results.append(self._failback_one(fo, already_stopped=True))
                except RemoteError as exc:
                    log.error("Failback failed for CT %s: %s", origin_vmid, exc)
                    with self.state.lock:
                        self.state["failback_cooldown"][origin_vmid] = now
                    self.state.save()
                    self.notifier.report(
                        f"Failback error: {fo['name']}",
                        [
                            f"❌ Failback error for **{fo['name']}** (CT {origin_vmid} ← CT {fo['failover_vmid']}): {exc}",
                            f"Failover CT {fo['failover_vmid']} was NOT destroyed.",
                        ],
                        level="error",
                    )

            self._record_runtime(status, active)
            return {"quorate": True, "active": True, "failovers": failover_results, "failbacks": failback_results}

    def failover_guest(self, vmid: int | str, target_node: str | None = None) -> dict:
        """Manually fail over a single LXC to target_node (or the best surviving online node)."""
        vmid_str = str(vmid)
        with self._lock:
            status = self.cluster.cluster_status()
            self.latest_status = status
            if not status.get("quorate"):
                raise RuntimeError("cluster is not quorate; refusing manual failover")
            nodes = status.get("nodes") or []
            guests = status.get("guests") or []
            offline = list(status.get("offline") or [])

            guest = next((g for g in guests if str(g.get("vmid")) == vmid_str), None)
            if guest is None:
                raise ValueError(f"guest {vmid_str} not found in cluster")
            if guest.get("type") != "lxc":
                raise ValueError(f"guest {vmid_str} is not an LXC")
            if guest.get("template"):
                raise ValueError(f"guest {vmid_str} is a template")
            if vmid_str in set(self.cfg.excluded_vmids):
                raise ValueError(f"guest {vmid_str} is in EXCLUDED_VMIDS")
            if not vmid_str.isdigit() or not (ORIGIN_MIN <= int(vmid_str) <= ORIGIN_MAX):
                raise ValueError(f"origin VMID {vmid_str} is outside allowed range {ORIGIN_MIN}-{ORIGIN_MAX}")
            tags = {t.lower() for t in parse_tags(guest.get("tags"))}
            if "failover" in tags:
                raise ValueError(f"guest {vmid_str} is already a failover LXC")
            fvmid = int(vmid_str) + FAILOVER_OFFSET
            if not (FAILOVER_MIN <= fvmid <= FAILOVER_MAX):
                raise ValueError(f"failover VMID {fvmid} is outside allowed range {FAILOVER_MIN}-{FAILOVER_MAX}")
            if any(str(g.get("vmid")) == str(fvmid) for g in guests):
                raise ValueError(f"failover LXC {fvmid} already exists in cluster")

            origin_node = str(guest.get("node") or "")
            if target_node:
                if target_node == origin_node:
                    raise ValueError(f"target node {target_node!r} cannot be the guest's current origin node")
                node_info = next((n for n in nodes if n.get("node") == target_node), None)
                if node_info is None or node_info.get("status") != "online" or target_node in offline:
                    raise ValueError(f"target node {target_node!r} is not online")
                chosen = target_node
            else:
                chosen = self.pick_target_node(nodes, guests, offline, exclude_nodes={origin_node})
                if not chosen:
                    raise RuntimeError("no surviving online target node available")
            return self._failover_one(guest, chosen)

    def failback_guest(self, origin_vmid: int | str) -> dict:
        """Manually fail back a failover LXC to its origin LXC."""
        origin_str = str(origin_vmid)
        with self._lock:
            status = self.cluster.cluster_status()
            self.latest_status = status
            if not status.get("quorate"):
                raise RuntimeError("cluster is not quorate; refusing manual failback")
            nodes = status.get("nodes") or []
            guests = status.get("guests") or []
            offline_set = set(status.get("offline") or [])
            online_nodes = {str(n.get("node")) for n in nodes if n.get("status") == "online"} - offline_set

            fo = next((f for f in discover_failovers(guests) if f["origin_vmid"] == origin_str), None)
            if fo is None:
                raise ValueError(f"no failover LXC found for origin VMID {origin_str}")
            if fo["origin_node"] not in online_nodes:
                raise RuntimeError(f"origin node {fo['origin_node']!r} is not online")
            return self._failback_one(fo)

    def status_summary(self) -> dict:
        """Read-only summary for MCP mover_status tool."""
        st = self.latest_status or {}
        guests = st.get("guests") or []
        with self.state.lock:
            offline_since = dict(self.state["offline_since"])
        return {
            "leader": self.leader.status(),
            "quorate": st.get("quorate"),
            "offline_nodes": list(st.get("offline") or []),
            "offline_since": offline_since,
            "reboot_lock": st.get("reboot_lock") or {"active": False, "age": None, "node": ""},
            "failovers": discover_failovers(guests),
            "down_minutes": self.cfg.down_minutes,
            "excluded_vmids": list(self.cfg.excluded_vmids),
        }

    def list_failovers(self) -> list[dict]:
        """List currently discovered failover LXCs (refreshing from cluster if reachable)."""
        try:
            st = self.cluster.cluster_status()
            self.latest_status = st
        except RemoteError:
            st = self.latest_status or {}
        return discover_failovers(st.get("guests") or [])

    def _record_runtime(self, status: dict, active: bool) -> None:
        if self.runtime is None:
            return
        findings: list[Finding] = []
        if not status.get("quorate"):
            findings.append(Finding("cluster:no-quorum", "Proxmox cluster is not quorate", severity="error"))
        for node in status.get("offline") or []:
            findings.append(Finding(f"node-offline:{node}", f"Proxmox node {node} is offline", severity="warning"))
        for fo in discover_failovers(status.get("guests") or []):
            findings.append(Finding(
                f"failover:{fo['failover_vmid']}",
                f"{fo['name']} running on failover CT {fo['failover_vmid']} ({fo['failover_node']}) for {fo['origin_node']}",
                severity="warning",
            ))
        self.runtime.record(findings, None)

    def loop(self) -> None:
        """Continuous poll loop with container health heartbeats."""
        within = max(120, self.cfg.poll_seconds * 4)
        while True:
            try:
                self.run_once()
            except Exception as exc:
                log.exception("Mover cycle failed: %s", exc)
            health.beat("mover", within)
            if self.runtime and self.runtime.wake.wait(self.cfg.poll_seconds):
                self.runtime.wake.clear()
            elif not self.runtime:
                self.sleep(self.cfg.poll_seconds)
