from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Finding:
    key: str  # stable identity, used for notification dedupe and escalation fingerprints
    summary: str
    severity: str = "warning"  # info | warning | error
    escalate: bool = False
    once: bool = False
    details: dict[str, Any] = field(default_factory=dict)
    section: str = ""
    line: str = ""
