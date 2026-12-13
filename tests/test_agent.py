import base64
import importlib.machinery
import importlib.util
import io
import os
import pathlib
import tarfile

import pytest
import yaml

from lxcmover_agent.__main__ import bus_tools
from lxcmover_agent.bus import Approvals, Runtime, make_handler
from lxcmover_agent.config import Config
from lxcmover_agent.leader import Leader
from lxcmover_agent.mover import Mover, discover_failovers, health_url_for
from lxcmover_agent.notify import Notifier
from lxcmover_agent.pve import Remote, RemoteError
from lxcmover_agent.state import State

ROOT = pathlib.Path(__file__).resolve().parent.parent


def load_node_cmd():
    path = ROOT / "node" / "lxcmover-cmd"
    loader = importlib.machinery.SourceFileLoader("lxcmover_cmd", str(path))
    spec = importlib.util.spec_from_loader("lxcmover_cmd", loader)
    mod = importlib.util.module_from_spec(spec)
    loader.exec_module(mod)
    return mod


class Clock:
    def __init__(self, start: float = 1_700_000_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeResponse:
    def __init__(self, status_code: int = 200, text: str = "ok", json_data: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.ok = 200 <= status_code < 300
        self._json = json_data

    def json(self):
        if self._json is None:
            raise ValueError("no json")
        return self._json


class RecordingNotifier(Notifier):
    def __init__(self, state: State):
        super().__init__([], 24, state)
        self.reports: list[tuple[str, list[str], str | None]] = []

    def report(self, title: str, lines: list[str], level: str | None = None) -> bool:
        self.reports.append((title, list(lines), level))
        return True


def make_tar_gz(entries: list[tuple]) -> bytes:
    """Build a tar.gz in memory. Each entry is (name, data_or_linktarget, tarfile_type[, mode])."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for entry in entries:
            name, payload, kind = entry[0], entry[1], entry[2]
            ti = tarfile.TarInfo(name=name)
            ti.type = kind
            if len(entry) > 3 and entry[3] is not None:
                ti.mode = entry[3]
            if kind == tarfile.REGTYPE:
                data = payload or b""
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
            elif kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
                ti.linkname = (payload or b"/etc/passwd").decode("utf-8")
                tf.addfile(ti)
            elif kind in (tarfile.CHRTYPE, tarfile.BLKTYPE):
                ti.devmajor, ti.devminor = 1, 3
                tf.addfile(ti)
            else:
                tf.addfile(ti)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. node/lxcmover-cmd: dispatch, guardrails, commands, tar validation
# ---------------------------------------------------------------------------

def test_cmd_dispatch_rejects_bad_commands_and_args():
    cmd = load_node_cmd()
    for bad in [
        "",
        "unknown-cmd",
        "cluster-status extra",
        "list-backups 201",
        "list-backups 201 pbs;rm -rf /",
        "guest-status 099",
        "stop-failover abc",
        "export-state 701 ../evil",
        "export-state 701 UPPER",
        "import-state 201 bad_name",
        "restore-failover 701 201 pve1 pbs:backup/ct/201/2026-04-01T02:00:05Z",
        "destroy-failover 701 extra",
    ]:
        with pytest.raises(cmd.Refused):
            cmd.dispatch(bad)


def test_cmd_cluster_status_and_reboot_lock(tmp_path, monkeypatch):
    cmd = load_node_cmd()
    lock_file = tmp_path / "janitor-reboot.lock"
    monkeypatch.setattr(cmd, "REBOOT_LOCK", str(lock_file))
    monkeypatch.setattr(cmd.socket, "gethostname", lambda: "pve1")
    monkeypatch.setattr(cmd, "quorum", lambda: (True, ["pve2"]))
    monkeypatch.setattr(
        cmd,
        "_resources",
        lambda kind: (
            [
                {"node": "pve1", "status": "online", "cpu": 0.1, "maxcpu": 8, "mem": 2, "maxmem": 16, "uptime": 5000},
                {"node": "pve2", "status": "offline", "cpu": 0.0, "maxcpu": 8, "mem": 0, "maxmem": 16, "uptime": 0},
            ]
            if kind == "node"
            else [{"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"}]
        ),
    )

    # Missing lock -> inactive
    res = cmd.dispatch("cluster-status")
    assert res["quorate"] is True
    assert res["offline"] == ["pve2"]
    assert res["reboot_lock"] == {"active": False, "age": None, "node": ""}

    # Active lock while pve2 is offline (age 120s < 600s)
    now = 1_700_000_500.0
    monkeypatch.setattr(cmd.time, "time", lambda: now)
    lock_file.write_text(f"{int(now - 120)} pve2\n", encoding="ascii")
    res = cmd.dispatch("cluster-status")
    assert res["reboot_lock"] == {"active": True, "age": 120, "node": "pve2"}

    # Expired lock (age 605s >= 600s) -> inactive
    lock_file.write_text(f"{int(now - 605)} pve2\n", encoding="ascii")
    res = cmd.dispatch("cluster-status")
    assert res["reboot_lock"]["active"] is False
    assert res["reboot_lock"]["age"] == 605

    # Node came back online with fresh uptime (uptime 40 < age 120) -> inactive
    lock_file.write_text(f"{int(now - 120)} pve2\n", encoding="ascii")
    monkeypatch.setattr(cmd, "quorum", lambda: (True, []))
    monkeypatch.setattr(
        cmd,
        "_resources",
        lambda kind: [{"node": "pve2", "status": "online", "uptime": 40}] if kind == "node" else [],
    )
    res = cmd.dispatch("cluster-status")
    assert res["reboot_lock"]["active"] is False


def test_cmd_list_backups_sorts_newest_first(monkeypatch):
    cmd = load_node_cmd()
    sample = "\n".join([
        "Volid                                                  Format  Type          Size VMID",
        "pbs:backup/ct/201/2026-03-30T02:00:05Z                 pbs-ct  backup   111111111 201",
        "pbs:backup/ct/201/2026-04-02T02:00:05Z                 pbs-ct  backup   333333333 201",
        "pbs:backup/ct/201/2026-04-01T02:00:05Z                 pbs-ct  backup   222222222 201",
    ])
    monkeypatch.setattr(cmd, "run", lambda argv, *a, **kw: (0, sample))
    res = cmd.dispatch("list-backups 201 pbs")
    assert res["vmid"] == "201"
    assert res["storage"] == "pbs"
    volids = [b["volid"] for b in res["backups"]]
    assert volids == [
        "pbs:backup/ct/201/2026-04-02T02:00:05Z",
        "pbs:backup/ct/201/2026-04-01T02:00:05Z",
        "pbs:backup/ct/201/2026-03-30T02:00:05Z",
    ]
    assert res["backups"][0]["size"] == 333333333
    assert res["backups"][0]["ctime"] > res["backups"][1]["ctime"] > res["backups"][2]["ctime"]


def test_cmd_restore_failover_guardrails_and_happy_path(monkeypatch):
    cmd = load_node_cmd()
    monkeypatch.setattr(cmd, "quorum", lambda: (True, ["pve2"]))
    monkeypatch.setattr(cmd, "_resources", lambda kind: [{"vmid": 201, "node": "pve2"}])
    monkeypatch.setattr(cmd.os.path, "exists", lambda p: False)
    monkeypatch.setattr(cmd.socket, "gethostname", lambda: "pve1")

    # Out of 700..799 range
    with pytest.raises(cmd.Refused, match="700 and 799"):
        cmd.dispatch("restore-failover 699 199 pve2 pbs:backup/ct/199/2026-04-01T02:00:05Z local-lvm")
    with pytest.raises(cmd.Refused, match="700 and 799"):
        cmd.dispatch("restore-failover 800 300 pve2 pbs:backup/ct/300/2026-04-01T02:00:05Z local-lvm")

    # Wrong offset (not origin + 500)
    with pytest.raises(cmd.Refused, match=r"\+ 500"):
        cmd.dispatch("restore-failover 702 201 pve2 pbs:backup/ct/201/2026-04-01T02:00:05Z local-lvm")

    # Path traversal in volid
    with pytest.raises(cmd.Refused, match="invalid backup volume"):
        cmd.dispatch("restore-failover 701 201 pve2 pbs:backup/../etc/passwd local-lvm")

    # Leading '-' option injection in volid storage prefix rejected by anchored VOLID_RE
    with pytest.raises(cmd.Refused, match="bad arguments"):
        cmd.dispatch("restore-failover 701 201 pve2 -pbs:backup/ct/201/2026-04-01T02:00:05Z local-lvm")

    # Backup volid belonging to a different origin VMID is rejected
    with pytest.raises(cmd.Refused, match="does not belong"):
        cmd.dispatch("restore-failover 701 201 pve2 pbs:backup/ct/202/2026-04-01T02:00:05Z local-lvm")
    with pytest.raises(cmd.Refused, match="does not belong"):
        cmd.dispatch("restore-failover 701 201 pve2 local:backup/vzdump-lxc-202-2026_04_01-02_00_05.tar.zst local-lvm")

    # Not quorate
    monkeypatch.setattr(cmd, "quorum", lambda: (False, ["pve2"]))
    with pytest.raises(cmd.Refused, match="not quorate"):
        cmd.dispatch("restore-failover 701 201 pve2 pbs:backup/ct/201/2026-04-01T02:00:05Z local-lvm")

    # Already exists in cluster
    monkeypatch.setattr(cmd, "quorum", lambda: (True, ["pve2"]))
    monkeypatch.setattr(cmd, "_resources", lambda kind: [{"vmid": 201}, {"vmid": 701}])
    with pytest.raises(cmd.Refused, match="already exists"):
        cmd.dispatch("restore-failover 701 201 pve2 pbs:backup/ct/201/2026-04-01T02:00:05Z local-lvm")

    # Happy path
    monkeypatch.setattr(cmd, "_resources", lambda kind: [{"vmid": 201, "node": "pve2"}])
    calls = []

    def fake_run(argv, *a, **kw):
        calls.append(argv)
        if argv[:4] == ["pct", "exec", "701", "--"]:
            return 0, "127.0.0.1 192.0.2.61\n"
        return 0, ""

    monkeypatch.setattr(cmd, "run", fake_run)
    monkeypatch.setattr(cmd.time, "sleep", lambda s: None)

    res = cmd.dispatch("restore-failover 701 201 pve2 pbs:backup/ct/201/2026-04-01T02:00:05Z local-lvm")
    assert res == {
        "vmid": "701",
        "origin_vmid": "201",
        "origin_node": "pve2",
        "node": "pve1",
        "ip": "192.0.2.61",
        "started": True,
    }
    assert calls[0] == [
        "pct", "restore", "701", "pbs:backup/ct/201/2026-04-01T02:00:05Z",
        "--storage", "local-lvm", "--unprivileged", "1", "--onboot", "0", "--start", "0",
    ]
    assert calls[1] == ["pct", "set", "701", "--tags", "failover;origin-201;origin-pve2", "--onboot", "0"]
    assert "agent" not in calls[1][4]
    assert calls[2] == ["pct", "start", "701"]


def test_cmd_stop_and_destroy_failover_guardrails(monkeypatch):
    cmd = load_node_cmd()
    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")

    # Out of range
    with pytest.raises(cmd.Refused, match="700 and 799"):
        cmd.dispatch("stop-failover 201")
    with pytest.raises(cmd.Refused, match="700 and 799"):
        cmd.dispatch("destroy-failover 201")

    # Missing failover tag
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "agent"})
    with pytest.raises(cmd.Refused, match="failover"):
        cmd.dispatch("stop-failover 701")
    with pytest.raises(cmd.Refused, match="failover"):
        cmd.dispatch("destroy-failover 701")

    # Stop falls back to pct stop if pct shutdown fails
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "failover;origin-201;origin-pve2"})
    running = {"701": True}
    calls = []

    def fake_run(argv, *a, **kw):
        calls.append(argv)
        if argv == ["pct", "status", "701"]:
            return 0, "status: running" if running["701"] else "status: stopped"
        if argv[:2] == ["pct", "shutdown"]:
            return 1, "timeout"
        if argv == ["pct", "stop", "701"]:
            running["701"] = False
            return 0, ""
        if argv == ["pct", "destroy", "701", "--purge"]:
            return 0, ""
        return 0, ""

    monkeypatch.setattr(cmd, "run", fake_run)
    assert cmd.dispatch("stop-failover 701") == {"vmid": "701", "stopped": True}
    assert ["pct", "shutdown", "701", "--timeout", "30"] in calls
    assert ["pct", "stop", "701"] in calls

    # Destroy stops if running, then purges
    running["701"] = True
    calls.clear()
    assert cmd.dispatch("destroy-failover 701") == {"vmid": "701", "destroyed": True}
    assert ["pct", "destroy", "701", "--purge"] in calls


def test_cmd_export_state_mounts_unmounts_and_packs(tmp_path, monkeypatch):
    cmd = load_node_cmd()
    rootfs = tmp_path / "rootfs"
    state_dir = rootfs / "var" / "lib" / "unifi-health-agent"
    state_dir.mkdir(parents=True)
    (state_dir / "state.json").write_text('{"ok": true}', encoding="utf-8")

    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "failover;origin-201;origin-pve2"})
    monkeypatch.setattr(cmd, "guest_running", lambda v, k: False)

    calls = []

    def fake_run(argv, *a, **kw):
        calls.append(argv)
        if argv == ["pct", "mount", "701"]:
            return 0, f"mounted CT 701 in '{rootfs}'\n"
        return 0, ""

    monkeypatch.setattr(cmd, "run", fake_run)
    res = cmd.dispatch("export-state 701 unifi-health-agent")
    assert res["has_state"] is True
    assert ["pct", "mount", "701"] in calls
    assert ["pct", "unmount", "701"] in calls

    raw = base64.b64decode(res["tar_gz_b64"])
    members = cmd.validate_tar_bytes(raw)
    assert [m.name for m in members] == ["state.json"]

    # uptime-kuma reads /opt/uptime-kuma/data
    kuma_dir = rootfs / "opt" / "uptime-kuma" / "data"
    kuma_dir.mkdir(parents=True)
    (kuma_dir / "kuma.db").write_bytes(b"sqlite-data")
    res_kuma = cmd.dispatch("export-state 701 uptime-kuma")
    assert res_kuma["has_state"] is True
    assert [m.name for m in cmd.validate_tar_bytes(base64.b64decode(res_kuma["tar_gz_b64"]))] == ["kuma.db"]

    # Missing state dir -> has_state False, still unmounts
    calls.clear()
    res_empty = cmd.dispatch("export-state 701 other-agent")
    assert res_empty == {"vmid": "701", "agent": "other-agent", "has_state": False, "tar_gz_b64": ""}
    assert ["pct", "unmount", "701"] in calls

    # Exceeding 50 MiB compressed limit is rejected and still unmounts
    monkeypatch.setattr(cmd, "MAX_STATE_BYTES", 5)
    calls.clear()
    with pytest.raises(cmd.Refused, match="limit"):
        cmd.dispatch("export-state 701 unifi-health-agent")
    assert ["pct", "unmount", "701"] in calls

    # Exceeding MAX_UNCOMPRESSED_BYTES incrementally is rejected and still unmounts
    monkeypatch.setattr(cmd, "MAX_STATE_BYTES", 50 * 1024 * 1024)
    monkeypatch.setattr(cmd, "MAX_UNCOMPRESSED_BYTES", 4)
    calls.clear()
    with pytest.raises(cmd.Refused, match="uncompressed"):
        cmd.dispatch("export-state 701 unifi-health-agent")
    assert ["pct", "unmount", "701"] in calls


def test_cmd_export_state_refuses_running_lxc(monkeypatch):
    cmd = load_node_cmd()
    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "failover;origin-201;origin-pve2"})
    monkeypatch.setattr(cmd, "guest_running", lambda v, k: True)
    calls = []
    monkeypatch.setattr(cmd, "run", lambda argv, *a, **kw: (calls.append(argv), (0, ""))[1])

    with pytest.raises(cmd.Refused, match="must be stopped"):
        cmd.dispatch("export-state 701 unifi-health-agent")
    assert calls == []


def test_cmd_export_state_clears_hardlink_inodes(tmp_path, monkeypatch):
    cmd = load_node_cmd()
    rootfs = tmp_path / "rootfs"
    state_dir = rootfs / "var" / "lib" / "unifi-health-agent"
    state_dir.mkdir(parents=True)
    f1 = state_dir / "a.txt"
    f1.write_text("same-content", encoding="utf-8")
    f2 = state_dir / "b.txt"
    try:
        os.link(f1, f2)
    except OSError:
        f2.write_text("same-content", encoding="utf-8")

    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "failover;origin-201;origin-pve2"})
    monkeypatch.setattr(cmd, "guest_running", lambda v, k: False)
    monkeypatch.setattr(
        cmd,
        "run",
        lambda argv, *a, **kw: (0, f"mounted CT 701 in '{rootfs}'\n") if argv == ["pct", "mount", "701"] else (0, ""),
    )

    res = cmd.dispatch("export-state 701 unifi-health-agent")
    members = cmd.validate_tar_bytes(base64.b64decode(res["tar_gz_b64"]))
    assert sorted(m.name for m in members) == ["a.txt", "b.txt"]
    assert all(m.isreg() and not m.islnk() for m in members)


def test_cmd_validate_tar_rejects_traversal_links_and_devices():
    cmd = load_node_cmd()

    # Valid archive passes
    good = make_tar_gz([("state.json", b"{}", tarfile.REGTYPE), ("sub/file.txt", b"hi", tarfile.REGTYPE)])
    assert len(cmd.validate_tar_bytes(good)) == 2

    # Absolute path
    bad_abs = make_tar_gz([("/etc/shadow", b"x", tarfile.REGTYPE)])
    with pytest.raises(cmd.Refused, match="absolute"):
        cmd.validate_tar_bytes(bad_abs)

    # Path traversal (..)
    bad_trav = make_tar_gz([("sub/../../etc/cron.d/pwn", b"x", tarfile.REGTYPE)])
    with pytest.raises(cmd.Refused, match="traversal"):
        cmd.validate_tar_bytes(bad_trav)

    # Symlink
    bad_sym = make_tar_gz([("link", b"/etc/passwd", tarfile.SYMTYPE)])
    with pytest.raises(cmd.Refused, match="symlink|hardlink"):
        cmd.validate_tar_bytes(bad_sym)

    # Hardlink
    bad_lnk = make_tar_gz([("hlink", b"state.json", tarfile.LNKTYPE)])
    with pytest.raises(cmd.Refused, match="symlink|hardlink"):
        cmd.validate_tar_bytes(bad_lnk)

    # Device node
    bad_dev = make_tar_gz([("null", None, tarfile.CHRTYPE)])
    with pytest.raises(cmd.Refused, match="device"):
        cmd.validate_tar_bytes(bad_dev)

    # FIFO
    bad_fifo = make_tar_gz([("pipe", None, tarfile.FIFOTYPE)])
    with pytest.raises(cmd.Refused, match="device|special"):
        cmd.validate_tar_bytes(bad_fifo)

    # Setuid / setgid bits rejected
    bad_suid = make_tar_gz([("helper", b"bin", tarfile.REGTYPE, 0o4755)])
    with pytest.raises(cmd.Refused, match="setuid/setgid"):
        cmd.validate_tar_bytes(bad_suid)
    bad_sgid = make_tar_gz([("helper", b"bin", tarfile.REGTYPE, 0o2755)])
    with pytest.raises(cmd.Refused, match="setuid/setgid"):
        cmd.validate_tar_bytes(bad_sgid)

    # NUL byte in member name rejected (encoded via PAX path header)
    bad_nul_buf = io.BytesIO()
    with tarfile.open(fileobj=bad_nul_buf, mode="w:gz", format=tarfile.PAX_FORMAT) as tf:
        ti = tarfile.TarInfo(name="placeholder")
        ti.pax_headers = {"path": "a\x00b"}
        ti.size = 1
        tf.addfile(ti, io.BytesIO(b"x"))
    with pytest.raises(cmd.Refused, match="invalid name"):
        cmd.validate_tar_bytes(bad_nul_buf.getvalue())

    # Uncompressed size cap triggers streaming abort
    orig_cap = cmd.MAX_UNCOMPRESSED_BYTES
    try:
        cmd.MAX_UNCOMPRESSED_BYTES = 10
        too_big = make_tar_gz([("a.bin", b"0123456", tarfile.REGTYPE), ("b.bin", b"0123456", tarfile.REGTYPE)])
        with pytest.raises(cmd.Refused, match="uncompressed"):
            cmd.validate_tar_bytes(too_big)
    finally:
        cmd.MAX_UNCOMPRESSED_BYTES = orig_cap


def test_cmd_import_state_guardrails_and_chown(monkeypatch):
    cmd = load_node_cmd()
    good_b64 = base64.b64encode(make_tar_gz([("state.json", b'{"a":1}', tarfile.REGTYPE)])).decode("ascii")

    # Refuses origin VMID outside 200..299 (including 112 and 701)
    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "agent"})
    monkeypatch.setattr(cmd, "guest_running", lambda v, k: True)
    for bad_vmid in ("112", "199", "300", "701"):
        with pytest.raises(cmd.Refused, match="200 and 299"):
            cmd.import_state(bad_vmid, "unifi-health-agent", stdin_text=good_b64)

    # Refuses failover-tagged LXC even if VMID is in 200..299
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "failover;origin-201;origin-pve2"})
    with pytest.raises(cmd.Refused, match="failover-tagged"):
        cmd.import_state("201", "unifi-health-agent", stdin_text=good_b64)

    # Refuses oversized base64 payload on bounded stdin read
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "agent"})
    monkeypatch.setattr(cmd, "MAX_B64_CHARS", 16)
    monkeypatch.setattr(cmd.sys, "stdin", io.StringIO("A" * 100))
    with pytest.raises(cmd.Refused, match="size limit"):
        cmd.import_state("201", "unifi-health-agent")
    monkeypatch.setattr(cmd, "MAX_B64_CHARS", (cmd.MAX_STATE_BYTES * 4 // 3) + 4096)

    # Refuses traversal archive before touching container
    bad_b64 = base64.b64encode(make_tar_gz([("../escape", b"x", tarfile.REGTYPE)])).decode("ascii")
    calls = []
    monkeypatch.setattr(cmd, "run", lambda argv, *a, **kw: (calls.append((argv, kw)), (0, ""))[1])
    with pytest.raises(cmd.Refused, match="traversal"):
        cmd.import_state("201", "unifi-health-agent", stdin_text=bad_b64)
    assert calls == []

    # Happy path for standard agent (checks hardened tar flags + chown + service restart)
    res = cmd.import_state("201", "unifi-health-agent", stdin_text=good_b64)
    assert res == {"vmid": "201", "agent": "unifi-health-agent", "imported": True, "files": 1}
    argvs = [c[0] for c in calls]
    assert ["pct", "exec", "201", "--", "systemctl", "stop", "unifi-health-agent.service"] in argvs
    assert [
        "pct", "exec", "201", "--", "tar", "-xzf", "-",
        "--no-same-owner", "--no-same-permissions", "--unlink-first",
        "-C", "/var/lib/unifi-health-agent",
    ] in argvs
    assert ["pct", "exec", "201", "--", "chown", "-R", "unifi-health-agent:unifi-health-agent", "/var/lib/unifi-health-agent"] in argvs
    assert ["pct", "exec", "201", "--", "systemctl", "restart", "unifi-health-agent.service"] in argvs

    # Happy path for uptime-kuma uses /opt/uptime-kuma/data and 1000:1000
    calls.clear()
    res_kuma = cmd.import_state("202", "uptime-kuma", stdin_text=good_b64)
    assert res_kuma["imported"] is True
    argvs = [c[0] for c in calls]
    assert ["pct", "exec", "202", "--", "chown", "-R", "1000:1000", "/opt/uptime-kuma/data"] in argvs


# ---------------------------------------------------------------------------
# 2. Leader Election & /health extension
# ---------------------------------------------------------------------------

def test_leader_primary_and_standby_takeover_and_yield():
    clock = Clock()
    peer_status = {"code": 200, "err": False}

    def fake_get(url, timeout=5):
        if peer_status["err"]:
            raise OSError("connection refused")
        return FakeResponse(peer_status["code"])

    primary = Leader("primary", "http://192.0.2.52:8765", peer_down_seconds=120, clock=clock, http_get=fake_get)
    assert primary.update(quorate=True) is True
    assert primary.update(quorate=False) is False

    standby = Leader("standby", "http://192.0.2.51:8765", peer_down_seconds=120, clock=clock, http_get=fake_get)
    # Peer healthy -> standby stays inactive
    assert standby.update(quorate=True) is False
    assert standby.peer_ok is True

    # Peer goes down -> timer starts, NOT promoted yet at t=0 or t=119
    peer_status["err"] = True
    assert standby.update(quorate=True) is False
    assert standby.peer_ok is False
    clock.sleep(119)
    assert standby.update(quorate=True) is False

    # At t=120, if NOT quorate -> still inactive!
    clock.sleep(1)
    assert standby.update(quorate=False) is False

    # At t=120 with quorum -> promotes to active!
    assert standby.update(quorate=True) is True
    assert standby.status()["active"] is True
    assert standby.status()["role"] == "standby"

    # Peer returns non-200 -> remains active
    peer_status["err"] = False
    peer_status["code"] = 503
    assert standby.update(quorate=True) is True

    # Peer answers HTTP 200 again -> immediately yields back to standby!
    peer_status["code"] = 200
    assert standby.update(quorate=True) is False
    assert standby.status()["active"] is False
    assert standby.status()["peer_ok"] is True
    assert standby.status()["peer_down_seconds"] == 0


def test_leader_primary_defers_while_standby_peer_still_active():
    clock = Clock()
    peer_body = {"ok": True, "role": "standby", "active": True}

    def fake_get(url, timeout=5):
        return FakeResponse(200, json_data=dict(peer_body))

    primary = Leader("primary", "http://192.0.2.52:8765", peer_down_seconds=120, clock=clock, http_get=fake_get)
    # Standby still reports active=True -> primary defers for safety
    assert primary.update(quorate=True) is False
    assert primary.status()["peer_active"] is True

    # Standby yields -> primary immediately takes over
    peer_body["active"] = False
    assert primary.update(quorate=True) is True
    assert primary.status()["peer_active"] is False


def test_cmd_guest_status(monkeypatch):
    cmd = load_node_cmd()
    monkeypatch.setattr(cmd, "guest_type", lambda v: "lxc")
    monkeypatch.setattr(cmd, "guest_running", lambda v, k: True)
    monkeypatch.setattr(cmd, "guest_config", lambda v, k: {"tags": "agent;high-priority"})
    monkeypatch.setattr(cmd.socket, "gethostname", lambda: "pve1")
    monkeypatch.setattr(cmd, "pvesh", lambda path: {"uptime": 4321})
    monkeypatch.setattr(cmd, "run", lambda argv, *a, **kw: (0, "127.0.0.1 192.0.2.42 ::1\n"))

    res = cmd.dispatch("guest-status 201")
    assert res == {
        "vmid": "201",
        "type": "lxc",
        "running": True,
        "uptime": 4321,
        "tags": ["agent", "high-priority"],
        "ip": "192.0.2.42",
    }

    monkeypatch.setattr(cmd, "guest_running", lambda v, k: False)
    res_off = cmd.dispatch("guest-status 201")
    assert res_off["running"] is False
    assert res_off["uptime"] is None
    assert res_off["ip"] == ""


def test_cmd_export_state_rejects_escaping_symlink(tmp_path, monkeypatch):
    cmd = load_node_cmd()
    rootfs = tmp_path / "rootfs"
    outside = tmp_path / "outside"
    outside.mkdir()
    target_dir = rootfs / "var" / "lib" / "bad-agent"
    target_dir.mkdir(parents=True)

    real_islink = os.path.islink
    real_realpath = os.path.realpath

    monkeypatch.setattr(cmd.os.path, "islink", lambda p: True if str(p) == str(target_dir) else real_islink(p))
    monkeypatch.setattr(cmd.os.path, "realpath", lambda p: str(outside) if str(p) == str(target_dir) else real_realpath(p))

    with pytest.raises(cmd.Refused, match="escapes"):
        cmd._safe_join_inside_rootfs(str(rootfs), "/var/lib/bad-agent")


def test_bus_health_endpoint_includes_extra_health():
    leader = Leader("primary", "", peer_down_seconds=120)
    leader.active = True
    leader.peer_ok = True
    approvals = Approvals("lxcmover", [], mode="code")
    handler_cls = make_handler("tok", {}, "lxcmover-agent", "1.0", approvals, extra_health_fn=leader.status)

    sent = {}
    handler = object.__new__(handler_cls)
    handler.path = "/health"
    handler._send = lambda status, body=None: sent.update({"status": status, "body": body})
    handler.do_GET()

    assert sent["status"] == 200
    data = sent["body"]
    assert data["ok"] is True
    assert data["agent"] == "lxcmover-agent"
    assert data["role"] == "primary"
    assert data["active"] is True
    assert data["peer_ok"] is True
    assert data["peer_down_seconds"] == 0


def test_config_from_env_defaults_and_validation(monkeypatch):
    monkeypatch.setenv("PVE_NODES", "pve1=192.0.2.11,pve2=192.0.2.12")
    monkeypatch.delenv("EXCLUDED_VMIDS", raising=False)
    monkeypatch.delenv("LXCMOVER_ROLE", raising=False)
    cfg = Config.from_env()
    assert cfg.excluded_vmids == ["204", "205"]
    assert cfg.role == "primary"
    assert cfg.down_minutes == 30
    assert cfg.peer_down_seconds == 120

    monkeypatch.setenv("LXCMOVER_ROLE", "invalid")
    with pytest.raises(SystemExit):
        Config.from_env()


# ---------------------------------------------------------------------------
# 3. Failover & Failback Engine (Mover)
# ---------------------------------------------------------------------------

class FakeMoverCluster:
    def __init__(self, status_fn):
        self.status_fn = status_fn
        self.calls: list[tuple] = []
        self.backups: dict[str, list[dict]] = {}
        self.restore_ips: dict[str, str] = {}
        self.exported_state: dict[str, dict] = {}
        self.origin_status_seq: dict[str, list[dict]] = {}

    def cluster_status(self, prefer=()):
        return self.status_fn()

    def call(self, host, request, *args, timeout=900, stdin_data=None):
        self.calls.append((host, request, args, stdin_data))
        if request == "list-backups":
            vmid, storage = args
            return {"vmid": vmid, "storage": storage, "backups": list(self.backups.get(vmid, []))}
        if request == "restore-failover":
            fvmid, ovmid, onode, volid, storage = args
            return {
                "vmid": fvmid,
                "origin_vmid": ovmid,
                "origin_node": onode,
                "node": host,
                "ip": self.restore_ips.get(fvmid, "192.0.2.71"),
                "started": True,
            }
        if request == "stop-failover":
            return {"vmid": args[0], "stopped": True}
        if request == "export-state":
            fvmid, agent = args
            return self.exported_state.get(fvmid, {"vmid": fvmid, "agent": agent, "has_state": False, "tar_gz_b64": ""})
        if request == "guest-status":
            vmid = args[0]
            seq = self.origin_status_seq.get(vmid)
            if seq:
                return seq.pop(0) if len(seq) > 1 else seq[0]
            return {"vmid": vmid, "type": "lxc", "running": True, "uptime": 30, "tags": ["agent"], "ip": "192.0.2.71"}
        if request == "import-state":
            return {"vmid": args[0], "agent": args[1], "imported": True, "files": 2}
        if request == "destroy-failover":
            return {"vmid": args[0], "destroyed": True}
        return {"ok": True}


def base_cfg(tmp_path, role="primary"):
    return Config(
        nodes={"pve1": "192.0.2.11", "pve2": "192.0.2.12", "pve3": "192.0.2.13"},
        down_minutes=30,
        poll_seconds=30,
        failback_boot_timeout=60,
        health_check_timeout=9,
        role=role,
        state_path=str(tmp_path / "state.json"),
    )


def test_health_url_mapping():
    assert health_url_for("uptime-kuma", "192.0.2.50") == "http://192.0.2.50:3001/api/entry-page"
    assert health_url_for("unifi-mcp", "192.0.2.50") == "http://192.0.2.50:3000/healthz"
    assert health_url_for("master-button-pusher", "192.0.2.50") == "http://192.0.2.50:8782/health"
    assert health_url_for("proxmox-janitor", "192.0.2.50") == "http://192.0.2.50:8765/health"


def test_mover_quorum_guard_and_reboot_lock_suppression(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    status = {
        "quorate": False,
        "offline": ["pve2"],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 2, "maxmem": 16},
            {"node": "pve2", "status": "offline", "mem": 0, "maxmem": 16},
            {"node": "pve3", "status": "online", "mem": 2, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))

    # Not quorate -> zero actions, no timer started
    res = mover.run_once()
    assert res["quorate"] is False
    assert cluster.calls == []
    assert state["offline_since"] == {}

    # Quorate, but reboot_lock is active for pve2 -> timer suppressed even after 35 minutes!
    status["quorate"] = True
    status["reboot_lock"] = {"active": True, "age": 60, "node": "pve2"}
    mover.run_once()
    clock.sleep(35 * 60)
    mover.run_once()
    assert state["offline_since"] == {}
    assert cluster.calls == []


def test_mover_failover_timing_exclusions_balancing_and_health(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    status = {
        "quorate": True,
        "offline": ["pve2"],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 8, "maxmem": 16},   # 2 running, 50% mem
            {"node": "pve2", "status": "offline", "mem": 0, "maxmem": 16},
            {"node": "pve3", "status": "online", "mem": 4, "maxmem": 16},   # 1 running, 25% mem (best first!)
        ],
        "guests": [
            {"vmid": 101, "name": "a", "node": "pve1", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 102, "name": "b", "node": "pve1", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 103, "name": "c", "node": "pve3", "type": "lxc", "status": "running", "tags": "agent"},
            # Offline node guests:
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},
            {"vmid": 202, "name": "uptime-kuma", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "app"},
            {"vmid": 204, "name": "lxcmover-1", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},  # excluded
            {"vmid": 205, "name": "lxcmover-2", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},  # excluded
            {"vmid": 206, "name": "already-up", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},
            {"vmid": 706, "name": "already-up", "node": "pve1", "type": "lxc", "status": "running", "tags": "failover;origin-206;origin-pve2"},
            {"vmid": 207, "name": "untagged-ct", "node": "pve2", "type": "lxc", "status": "unknown", "tags": ""},
            {"vmid": 208, "name": "vm-not-lxc", "node": "pve2", "type": "qemu", "status": "unknown", "tags": "agent"},
            {"vmid": 112, "name": "hermesagent", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},  # below ORIGIN_MIN (200)
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    cluster.backups["201"] = [{"volid": "pbs:backup/ct/201/2026-04-02T02:00:05Z", "ctime": 200, "size": 100}]
    cluster.backups["202"] = [{"volid": "pbs:backup/ct/202/2026-04-02T02:00:05Z", "ctime": 200, "size": 100}]
    cluster.restore_ips["701"] = "192.0.2.81"
    cluster.restore_ips["702"] = "192.0.2.82"

    checked_urls = []

    def fake_get(url, timeout=5):
        checked_urls.append(url)
        return FakeResponse(200)

    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep, http_get=fake_get)

    # First check starts offline timer; 29 minutes later still no failover
    mover.run_once()
    clock.sleep(29 * 60)
    res_early = mover.run_once()
    assert res_early["failovers"] == []
    assert cluster.calls == []

    # At 30 minutes -> fails over 201 and 202 (skips 204, 205, 206, 207, 208)
    clock.sleep(60)
    res = mover.run_once()
    assert [r["origin_vmid"] for r in res["failovers"]] == ["201", "202"]
    # 201 goes to pve3 (1 running, 25% mem); then pve3 has 2 running (25% mem) vs pve1 2 running (50% mem) -> pve3 wins tiebreak by lower mem ratio
    assert res["failovers"][0]["failover_node"] == "pve3"
    assert res["failovers"][0]["failover_vmid"] == "701"
    assert res["failovers"][1]["failover_vmid"] == "702"
    assert "http://192.0.2.81:8765/health" in checked_urls
    assert "http://192.0.2.82:3001/api/entry-page" in checked_urls
    assert len(notifier.reports) == 2


def test_mover_failback_full_state_sync_and_purge(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)  # empty state! simulates freshly promoted standby discovering failovers from tags
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    status = {
        "quorate": True,
        "offline": [],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "online", "mem": 4, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "stopped", "tags": "agent"},
            {"vmid": 701, "name": "unifi-health-agent", "node": "pve1", "type": "lxc", "status": "running",
             "tags": "failover;origin-201;origin-pve2"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    b64_payload = base64.b64encode(make_tar_gz([("state.json", b"{}", tarfile.REGTYPE)])).decode("ascii")
    cluster.exported_state["701"] = {"vmid": "701", "agent": "unifi-health-agent", "has_state": True, "tar_gz_b64": b64_payload}
    cluster.origin_status_seq["201"] = [
        {"vmid": "201", "type": "lxc", "running": False, "ip": ""},
        {"vmid": "201", "type": "lxc", "running": True, "ip": "192.0.2.91"},
    ]

    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))
    res = mover.run_once()
    assert len(res["failbacks"]) == 1
    fb = res["failbacks"][0]
    assert fb["ok"] is True
    assert fb["destroyed"] is True
    assert fb["state_imported"] is True

    # Verify exact operational order!
    ops = [(host, req, args) for host, req, args, _ in cluster.calls]
    assert ops == [
        ("pve1", "stop-failover", ("701",)),
        ("pve1", "export-state", ("701", "unifi-health-agent")),
        ("pve2", "guest-status", ("201",)),
        ("pve2", "guest-status", ("201",)),
        ("pve2", "import-state", ("201", "unifi-health-agent")),
        ("pve1", "destroy-failover", ("701",)),
    ]
    # Verify tar_gz_b64 passed on stdin to import-state
    import_call = [c for c in cluster.calls if c[1] == "import-state"][0]
    assert import_call[3] == b64_payload
    assert any("Failback complete" in r[0] for r in notifier.reports)


def test_mover_failback_two_phase_stops_all_before_export(tmp_path, monkeypatch):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    beats = []
    monkeypatch.setattr("lxcmover_agent.mover.health.beat", lambda name, within: beats.append((name, within)))

    status = {
        "quorate": True,
        "offline": [],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve3", "status": "online", "mem": 4, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 202, "name": "uptime-kuma", "node": "pve2", "type": "lxc", "status": "running", "tags": "app"},
            {"vmid": 701, "name": "unifi-health-agent", "node": "pve1", "type": "lxc", "status": "running",
             "tags": "failover;origin-201;origin-pve2"},
            {"vmid": 702, "name": "uptime-kuma", "node": "pve3", "type": "lxc", "status": "running",
             "tags": "failover;origin-202;origin-pve2"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    cluster.origin_status_seq["201"] = [{"vmid": "201", "type": "lxc", "running": True, "ip": "192.0.2.91"}]
    cluster.origin_status_seq["202"] = [{"vmid": "202", "type": "lxc", "running": True, "ip": "192.0.2.92"}]

    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))
    res = mover.run_once()
    assert len(res["failbacks"]) == 2
    assert all(fb["ok"] and fb["destroyed"] for fb in res["failbacks"])

    # Phase 1 MUST stop BOTH 701 and 702 before ANY export-state begins!
    reqs = [(req, args[0]) for _, req, args, _ in cluster.calls]
    assert reqs[:2] == [("stop-failover", "701"), ("stop-failover", "702")]
    first_export_idx = next(i for i, (r, _) in enumerate(reqs) if r == "export-state")
    assert first_export_idx == 2
    assert len(beats) >= 4


def test_discover_failovers_enforces_range_and_failover_guest_guardrails(tmp_path):
    # discover_failovers ignores out-of-range failover VMIDs and mismatched origin IDs
    found = discover_failovers([
        {"vmid": 699, "name": "too-low", "node": "pve1", "type": "lxc", "tags": "failover;origin-199;origin-pve2"},
        {"vmid": 800, "name": "too-high", "node": "pve1", "type": "lxc", "tags": "failover;origin-300;origin-pve2"},
        {"vmid": 701, "name": "mismatch", "node": "pve1", "type": "lxc", "tags": "failover;origin-202;origin-pve2"},
        {"vmid": 703, "name": "good", "node": "pve1", "type": "lxc", "tags": "failover;origin-203;origin-pve2"},
    ])
    assert [f["failover_vmid"] for f in found] == ["703"]

    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    status = {
        "quorate": True,
        "offline": [],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "online", "mem": 4, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 112, "name": "hermesagent", "node": "pve2", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 204, "name": "lxcmover-1", "node": "pve2", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 210, "name": "tmpl-ct", "node": "pve2", "type": "lxc", "status": "stopped", "template": 1, "tags": "agent"},
            {"vmid": 201, "name": "unifi-mcp", "node": "pve2", "type": "lxc", "status": "running", "tags": "app"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))

    with pytest.raises(ValueError, match="200-299"):
        mover.failover_guest(112, target_node="pve1")
    with pytest.raises(ValueError, match="EXCLUDED_VMIDS"):
        mover.failover_guest(204, target_node="pve1")
    with pytest.raises(ValueError, match="template"):
        mover.failover_guest(210, target_node="pve1")
    with pytest.raises(ValueError, match="origin node"):
        mover.failover_guest(201, target_node="pve2")


def test_mover_failback_keeps_failover_when_origin_unhealthy(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)

    status = {
        "quorate": True,
        "offline": [],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "online", "mem": 4, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "running", "tags": "agent"},
            {"vmid": 701, "name": "unifi-health-agent", "node": "pve1", "type": "lxc", "status": "running",
             "tags": "failover;origin-201;origin-pve2"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    cluster.origin_status_seq["201"] = [{"vmid": "201", "type": "lxc", "running": True, "ip": "192.0.2.91"}]

    # Origin HTTP health check always returns 500
    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(500))
    res = mover.run_once()
    assert len(res["failbacks"]) == 1
    fb = res["failbacks"][0]
    assert fb["ok"] is False
    assert fb["destroyed"] is False
    assert fb["healthy"] is False

    reqs = [req for _, req, _, _ in cluster.calls]
    assert "stop-failover" in reqs
    assert "destroy-failover" not in reqs  # MUST NOT purge failover LXC!
    assert any("health check failed" in r[0].lower() and r[2] == "error" for r in notifier.reports)


def test_manual_failover_failback_and_mcp_tools(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path)
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    leader = Leader("primary", "", clock=clock)
    runtime = Runtime("lxcmover")

    status = {
        "quorate": True,
        "offline": [],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "online", "mem": 4, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-mcp", "node": "pve2", "type": "lxc", "status": "running", "tags": "app"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    cluster.backups["201"] = [{"volid": "pbs:backup/ct/201/2026-04-02T02:00:05Z", "ctime": 200, "size": 100}]
    mover = Mover(cluster, cfg, leader, notifier, state, runtime=runtime, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))

    tools = {t.name: t for t in bus_tools(mover, runtime)}
    assert tools["mover_status"].read_only is True
    assert tools["mover_list_failovers"].read_only is True
    assert tools["mover_failover_guest"].read_only is False
    assert tools["mover_failback_guest"].read_only is False

    res_fo = mover.failover_guest(201, target_node="pve1")
    assert res_fo["ok"] is True
    assert res_fo["failover_vmid"] == "701"
    assert res_fo["failover_node"] == "pve1"

    # Now add 701 to cluster inventory and test manual failback
    status["guests"].append({
        "vmid": 701, "name": "unifi-mcp", "node": "pve1", "type": "lxc", "status": "running",
        "tags": "failover;origin-201;origin-pve2",
    })
    assert len(mover.list_failovers()) == 1
    res_fb = mover.failback_guest(201)
    assert res_fb["ok"] is True
    assert res_fb["destroyed"] is True


def test_mover_standby_skips_until_promoted(tmp_path):
    clock = Clock()
    cfg = base_cfg(tmp_path, role="standby")
    state = State(cfg.state_path)
    notifier = RecordingNotifier(state)
    peer = {"ok": True}

    def peer_get(url, timeout=5):
        if not peer["ok"]:
            raise OSError("down")
        return FakeResponse(200)

    leader = Leader("standby", "http://192.0.2.51:8765", peer_down_seconds=120, clock=clock, http_get=peer_get)
    status = {
        "quorate": True,
        "offline": ["pve2"],
        "nodes": [
            {"node": "pve1", "status": "online", "mem": 4, "maxmem": 16},
            {"node": "pve2", "status": "offline", "mem": 0, "maxmem": 16},
        ],
        "guests": [
            {"vmid": 201, "name": "unifi-health-agent", "node": "pve2", "type": "lxc", "status": "unknown", "tags": "agent"},
        ],
        "reboot_lock": {"active": False, "age": None, "node": ""},
    }
    cluster = FakeMoverCluster(lambda: status)
    cluster.backups["201"] = [{"volid": "pbs:backup/ct/201/2026-04-02T02:00:05Z", "ctime": 200, "size": 100}]
    mover = Mover(cluster, cfg, leader, notifier, state, clock=clock, sleep=clock.sleep,
                  http_get=lambda url, timeout=5: FakeResponse(200))

    # Peer healthy -> standby takes zero actions, does not even record offline_since
    r1 = mover.run_once()
    assert r1["active"] is False
    assert state["offline_since"] == {}
    assert cluster.calls == []

    # Peer goes down -> after 120s standby promotes and begins tracking offline node
    peer["ok"] = False
    assert mover.run_once()["active"] is False
    clock.sleep(120)
    r2 = mover.run_once()
    assert r2["active"] is True
    assert "pve2" in state["offline_since"]


def test_pve_remote_passes_stdin_data():
    seen = {}

    def fake_runner(cmd, **kwargs):
        seen["cmd"] = cmd
        seen["kwargs"] = kwargs

        class P:
            returncode = 0
            stdout = '{"imported": true, "files": 1}\n'
            stderr = ""

        return P()

    remote = Remote({"pve1": "192.0.2.11"}, "/k", "/kh", runner=fake_runner)
    res = remote.call("pve1", "import-state", "201", "unifi-health-agent", stdin_data="YWJj")
    assert res == {"imported": True, "files": 1}
    assert seen["kwargs"]["input"] == "YWJj"


# ---------------------------------------------------------------------------
# 4. Workflow YAML & shared-file verification
# ---------------------------------------------------------------------------

def test_workflows_parse_and_support_dual_instance_lxc():
    priv = yaml.safe_load((ROOT / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8"))
    pub = yaml.safe_load((ROOT / ".public" / "overlay" / ".github" / "workflows" / "deploy.yml").read_text(encoding="utf-8"))

    for wf in (priv, pub):
        deploy = wf["jobs"]["deploy"]
        assert deploy["runs-on"] == ["self-hosted", "proxmox"]
        assert deploy["env"]["DEPLOY_TARGET"] == "${{ vars.DEPLOY_TARGET || 'lxc' }}"
        ship = next(s for s in deploy["steps"] if s.get("name") == "Ship, build and run")
        assert "IFS=','" in ship["run"]
        assert "xargs" not in ship["run"]
        assert 'raw_host%%[![:space:]]*' in ship["run"]
        assert "agent-lxc-deploy" in ship["run"]
        assert "agent-deploy" in ship["run"]

    assert "sync-public" in priv["jobs"]
    assert "sync-public" not in pub["jobs"]
    assert "docker-build" in pub["jobs"]
    assert pub["jobs"]["test"]["runs-on"] == "ubuntu-latest"


def test_main_scheduler_does_not_consume_runtime_wake():
    src = (ROOT / "lxcmover_agent" / "__main__.py").read_text(encoding="utf-8")
    assert "runtime.wake.wait" not in src
    assert "runtime.wake.clear" not in src
    assert "time.sleep(30)" in src
