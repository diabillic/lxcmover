"""Settings from the environment (agent.env + per-LXC EXTRA_ENV)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    try:
        return int(raw) if raw else default
    except ValueError:
        raise SystemExit(f"{name} must be a whole number, got {raw!r}") from None


def _list(name: str) -> list[str]:
    return [x.strip() for x in os.environ.get(name, "").replace("\n", ",").split(",") if x.strip()]


def _pairs(name: str, example: str) -> dict[str, str]:
    out = {}
    for item in _list(name):
        key, sep, addr = item.partition("=")
        if not sep or not key.strip() or not addr.strip():
            raise SystemExit(f"{name} entries must be name=address (e.g. {example}), got {item!r}")
        out[key.strip()] = addr.strip()
    return out


DEFAULT_EXCLUDED_VMIDS = ("204", "205")
DEFAULT_FAILOVER_TAGS = ("agent", "app")


@dataclass
class Config:
    nodes: dict[str, str]  # Proxmox node name -> SSH address
    ssh_key: str = "/var/lib/lxcmover-agent/.ssh/id_ed25519"
    known_hosts: str = "/var/lib/lxcmover-agent/known_hosts"
    timezone: str = "UTC"

    # Failover / failback policy
    backup_storage: str = "pbs"
    restore_storage: str = "local-lvm"
    down_minutes: int = 30
    poll_seconds: int = 30
    failback_boot_timeout: int = 180
    health_check_timeout: int = 60
    excluded_vmids: list[str] = field(default_factory=lambda: list(DEFAULT_EXCLUDED_VMIDS))
    failover_tags: list[str] = field(default_factory=lambda: list(DEFAULT_FAILOVER_TAGS))

    # Active/standby leader election
    role: str = "primary"  # "primary" or "standby"
    peer_url: str = ""
    peer_down_seconds: int = 120

    # State & notifications
    state_path: str = "/var/lib/lxcmover-agent/state.json"
    notify_urls: list[str] = field(default_factory=list)
    renotify_hours: int = 24

    # Agent bus (MCP)
    bus_token: str = ""
    bus_port: int = 8765
    bot_alert_url: str = ""
    approval_urls: list[str] = field(default_factory=list)
    approval_mode: str = "code"

    @classmethod
    def from_env(cls) -> "Config":
        nodes = _pairs("PVE_NODES", "pve1=192.0.2.11")
        if not nodes:
            raise SystemExit("PVE_NODES is required (e.g. pve1=192.0.2.11,pve2=192.0.2.12)")
        role = os.environ.get("LXCMOVER_ROLE", "").strip().lower() or "primary"
        if role not in ("primary", "standby"):
            raise SystemExit(f"LXCMOVER_ROLE must be 'primary' or 'standby', got {role!r}")
        raw_excluded = os.environ.get("EXCLUDED_VMIDS")
        excluded = list(DEFAULT_EXCLUDED_VMIDS) if raw_excluded is None else _list("EXCLUDED_VMIDS")
        raw_tags = os.environ.get("FAILOVER_TAGS")
        tags = list(DEFAULT_FAILOVER_TAGS) if raw_tags is None else [t.lower() for t in _list("FAILOVER_TAGS")]
        return cls(
            nodes=nodes,
            ssh_key=os.environ.get("SSH_KEY", "").strip() or cls.ssh_key,
            known_hosts=os.environ.get("KNOWN_HOSTS", "").strip() or cls.known_hosts,
            timezone=os.environ.get("TIMEZONE", "").strip() or "UTC",
            backup_storage=os.environ.get("BACKUP_STORAGE", "").strip() or cls.backup_storage,
            restore_storage=os.environ.get("RESTORE_STORAGE", "").strip() or cls.restore_storage,
            down_minutes=max(1, _int("DOWN_MINUTES", 30)),
            poll_seconds=max(10, _int("POLL_SECONDS", 30)),
            failback_boot_timeout=max(15, _int("FAILBACK_BOOT_TIMEOUT", 180)),
            health_check_timeout=max(5, _int("HEALTH_CHECK_TIMEOUT", 60)),
            excluded_vmids=excluded,
            failover_tags=tags,
            role=role,
            peer_url=os.environ.get("LXCMOVER_PEER_URL", "").strip(),
            peer_down_seconds=max(10, _int("PEER_DOWN_SECONDS", 120)),
            state_path=os.environ.get("STATE_PATH", cls.state_path).strip() or cls.state_path,
            notify_urls=_list("NOTIFY_URLS"),
            renotify_hours=_int("RENOTIFY_HOURS", 24),
            bus_token=os.environ.get("AGENT_BUS_TOKEN", "").strip(),
            bus_port=_int("AGENT_BUS_PORT", 8765),
            bot_alert_url=os.environ.get("BOT_ALERT_URL", "").strip(),
            approval_urls=_list("APPROVAL_NOTIFY_URLS"),
            approval_mode=os.environ.get("APPROVAL_MODE", "").strip().lower() or "code",
        )
