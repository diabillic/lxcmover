"""Entry point: python -m lxcmover_agent [--once]."""

from __future__ import annotations

import argparse
import logging
import os
import threading
import time

from . import health
from .bus import Approvals, BusTool, Runtime, schema, serve_mcp
from .config import Config
from .leader import Leader
from .mover import Mover
from .notify import Notifier
from .pve import Cluster
from .state import State

log = logging.getLogger("lxcmover_agent")


def bus_tools(mover: Mover, runtime: Runtime) -> list[BusTool]:
    """MCP tools: read-only status/listing plus approval-gated manual failover/failback."""
    return runtime.common_tools(check_is_destructive=False) + [
        BusTool(
            "mover_status",
            "LXC Mover status: leader role/active/peer health, cluster quorum, offline node timers, reboot lock, and active failovers.",
            schema(),
            mover.status_summary,
            read_only=True,
        ),
        BusTool(
            "mover_list_failovers",
            "List all currently active failover LXCs discovered from cluster inventory tags.",
            schema(),
            mover.list_failovers,
            read_only=True,
        ),
        BusTool(
            "mover_failover_guest",
            "Restore an LXC's newest PBS backup into a failover LXC (origin VMID + 500) on a surviving online node and start it.",
            schema(
                {
                    "vmid": {"type": "integer", "description": "Origin LXC VMID (e.g. 201)"},
                    "target_node": {"type": "string", "description": "Optional surviving Proxmox node name"},
                },
                required=["vmid"],
            ),
            mover.failover_guest,
            read_only=False,
        ),
        BusTool(
            "mover_failback_guest",
            "Fail back a running failover LXC to its origin LXC with state sync, health check, and cleanup.",
            schema(
                {"origin_vmid": {"type": "integer", "description": "Origin LXC VMID (e.g. 201)"}},
                required=["origin_vmid"],
            ),
            mover.failback_guest,
            read_only=False,
        ),
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Proxmox LXC HA failover and failback agent")
    parser.add_argument("--once", action="store_true", help="run one poll cycle, then exit")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = Config.from_env()
    state = State(cfg.state_path)
    footer = f"role={cfg.role} · down={cfg.down_minutes}m · backup={cfg.backup_storage} -> {cfg.restore_storage}"
    notifier = Notifier(cfg.notify_urls, cfg.renotify_hours, state, cfg.bot_alert_url, cfg.bus_token, footer)
    runtime = Runtime("lxcmover", revision=_revision())
    cluster = Cluster(cfg.nodes, cfg.ssh_key, cfg.known_hosts)
    leader = Leader(cfg.role, cfg.peer_url, cfg.peer_down_seconds)
    mover = Mover(cluster, cfg, leader, notifier, state, runtime=runtime)

    if args.once:
        mover.run_once()
        return

    approvals = Approvals("lxcmover", cfg.approval_urls, mode=cfg.approval_mode)
    health.reset()
    if cfg.bus_token and cfg.bus_port:
        serve_mcp(
            "0.0.0.0",
            cfg.bus_port,
            cfg.bus_token,
            bus_tools(mover, runtime),
            "lxcmover-agent",
            approvals,
            extra_health_fn=leader.status,
        )
        health.endpoint("agent bus", f"http://127.0.0.1:{cfg.bus_port}/health")

    log.info(
        "Starting lxcmover-agent: role=%s peer=%s nodes=%s down=%sm poll=%ss backup=%s restore=%s bus=%s",
        cfg.role,
        cfg.peer_url or "none",
        ",".join(cfg.nodes),
        cfg.down_minutes,
        cfg.poll_seconds,
        cfg.backup_storage,
        cfg.restore_storage,
        bool(cfg.bus_token),
    )

    threading.Thread(target=mover.loop, name="lxcmover-loop", daemon=True).start()
    while True:
        health.beat("scheduler", 120)
        time.sleep(30)


def _revision() -> str:
    try:
        with open(os.path.join(os.path.dirname(__file__), "..", "REVISION"), encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return "dev"


if __name__ == "__main__":
    main()
