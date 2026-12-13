# lxcmover-agent

Automatic Proxmox LXC high-availability failover (via Proxmox Backup Server restore) and state-synced failback, designed to run as an active/standby pair across two Proxmox nodes.

## How it works

1. **Cluster & Quorum Guard** — Every cycle queries a Proxmox node over SSH through the forced-command script [`node/lxcmover-cmd`](node/lxcmover-cmd). Zero actions are ever taken when the cluster is not quorate.
2. **Active/Standby Leader Election** — Two instances run on separate Proxmox nodes (`LXCMOVER_ROLE=primary` and `LXCMOVER_ROLE=standby`). The primary acts whenever the cluster is quorate; the standby probes `LXCMOVER_PEER_URL` (`/health`) each cycle, promotes only after the peer has been continuously unreachable or non-200 for `PEER_DOWN_SECONDS` (default 120s) while quorate, and yields immediately when the primary answers HTTP 200 again.
3. **Planned Reboot Suppression** — Reads `/etc/pve/janitor-reboot.lock`. When a planned reboot lock is active (< 600s and lock node still rebooting), offline timers are suppressed so routine patching reboots never trigger failover.
4. **Automatic Failover** — Once a node stays offline for `DOWN_MINUTES` (default 30 min), eligible LXCs tagged `agent` or `app` (excluding `failover`-tagged guests and `EXCLUDED_VMIDS`, default `204,205`) are restored from their newest PBS backup into `failover_vmid = origin_vmid + 500` (enforced `700..799`) on the least-loaded surviving online node, preserving MAC/network/CPU/RAM, tagged `failover;origin-<vmid>;origin-<node>` with `--onboot 0`, started, verified over HTTP, and reported via notifications.
5. **State-Synced Failback** — Discovers failover LXCs directly from cluster inventory tags (surviving leader switchovers). When the origin node returns online:
   - Stops the failover LXC immediately (releasing its MAC/IP).
   - Exports the agent state directory (`/opt/uptime-kuma/data` for `uptime-kuma`, else `/var/lib/<agent-name>`) as a validated tar.gz (capped at 50 MiB).
   - Waits up to `FAILBACK_BOOT_TIMEOUT` (default 180s) for the origin LXC to start and obtain an IP.
   - Imports the state archive into the origin LXC (validating every tar member against path traversal, symlinks, hardlinks, and device files; stopping/restarting `<agent>.service` and fixing ownership).
   - Verifies HTTP health on the origin LXC.
   - Purges the failover LXC **only** if the origin LXC passes its HTTP health check; otherwise keeps the failover LXC stopped and alerts operators.

## Proxmox Node Forced Command

Install [`node/lxcmover-cmd`](node/lxcmover-cmd) at `/usr/local/sbin/lxcmover-cmd` (`chmod 0755`) on every Proxmox node and pin the agent's SSH public key in `/root/.ssh/authorized_keys`:

```text
command="/usr/local/sbin/lxcmover-cmd",restrict ssh-ed25519 AAAA... lxcmover-agent
```

Allowed commands (strict regex validation, JSON-only stdout):
- `cluster-status`
- `list-backups VMID STORAGE`
- `restore-failover FAILOVER_VMID ORIGIN_VMID ORIGIN_NODE VOLID STORAGE`
- `guest-status VMID`
- `stop-failover FAILOVER_VMID`
- `export-state FAILOVER_VMID AGENT_NAME`
- `import-state ORIGIN_VMID AGENT_NAME` (reads base64 tar.gz from stdin)
- `destroy-failover FAILOVER_VMID`

## MCP Tools & Health Endpoint

- `GET /health` returns `{"ok": true, "agent": "lxcmover-agent", "role": "...", "active": true/false, "peer_ok": true/false/null, "peer_down_seconds": 0}`.
- Read-only MCP tools: `agent_status`, `agent_last_diagnosis`, `agent_run_check`, `mover_status`, `mover_list_failovers`.
- Approval-gated destructive MCP tools: `mover_failover_guest`, `mover_failback_guest`.

## Dual-Instance Deployment

Set `AGENT_HOST` to a comma-separated list of LXC addresses (e.g., `192.0.2.51,192.0.2.52`). One push to `main` deploys to both instances. Keep instance-specific `LXCMOVER_ROLE` and `LXCMOVER_PEER_URL` in each LXC's `/etc/agents/lxcmover-agent.lxc` via `EXTRA_ENV` so shared `agent.env` stays identical across both hosts.

## Local Development & Tests

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt pytest pyyaml
.venv/bin/python -m pytest -q
```
