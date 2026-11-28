from wf_peering.protocol import network
from wf_peering.services import IdentityService, JournalService
from wf_peering.settings import settings
from dataclasses import dataclass, field
from datetime import datetime, timedelta

ALIVE_TICKS = 3


@dataclass
class Entry:
    node: str
    role: str
    since: datetime | None = None
    last: datetime | None = None
    seq: int = 0
    upstream: str | None = None
    via: str | None = None
    state: dict = field(default_factory=dict)
    removed: bool = False

    @property
    def reference(self) -> datetime | None:
        return self.last or self.since


class LivenessService:
    entries: dict[str, Entry] = {}
    loads: dict[str, dict] = {}
    now: datetime | None = None
    interval: int = 30
    tick: dict | None = None
    tick_body: dict | None = None
    returned: int = 0

    @classmethod
    def reset(cls):
        cls.entries, cls.loads = {}, {}
        cls.now, cls.tick, cls.tick_body, cls.returned = None, None, None, 0

    @classmethod
    def window(cls) -> float:
        return ALIVE_TICKS * cls.interval

    @classmethod
    def limit(cls) -> float | None:
        return settings.inactive_hours * 3600 if settings.inactive_hours > 0 else None

    @classmethod
    def newer(cls, body: dict) -> bool:
        if cls.tick_body is None: return True
        moment = network.parse_ts(body["ts"])
        if body["boot"] == cls.tick_body["boot"]: return body["seq"] > cls.tick_body["seq"]
        return moment > cls.now

    @classmethod
    async def observe_tick(cls, obj: dict, body: dict, members=None) -> bool:
        if not cls.newer(body): return False
        moment = network.parse_ts(body["ts"])
        if cls.now is not None:
            gap = (moment - cls.now).total_seconds() - max(cls.interval, body["interval"])
            if gap > cls.window():
                shift = timedelta(seconds=gap)
                for entry in cls.entries.values():
                    if entry.last is not None: entry.last += shift
                    if entry.since is not None: entry.since += shift
        cls.now, cls.interval, cls.tick, cls.tick_body = moment, body["interval"], obj, body
        if members is not None: cls.register(members)
        await cls.sweep()
        return True

    @classmethod
    def register(cls, members):
        for member in members.members.values():
            if member.revoked_at is not None:
                cls.entries.pop(member.node, None)
                continue
            if member.node not in cls.entries and member.node != IdentityService.node_id():
                cls.entries[member.node] = Entry(member.node, member.role, since=cls.now)

    @classmethod
    async def ack(cls, body: dict, via: str | None = None) -> str:
        if body["by"] == IdentityService.node_id(): return "self"
        if cls.now is None or cls.tick_body is None: return "no-clock"
        lag = 0 if body["tick"] == network.object_id(cls.tick) else max(0, cls.tick_body["seq"] - body["seq"])
        moment = cls.now - timedelta(seconds=min(lag, ALIVE_TICKS + 1) * cls.interval)
        entry = cls.entries.get(body["by"])
        if entry is None:
            entry = cls.entries[body["by"]] = Entry(body["by"], body["role"], since=moment)
        if entry.last is not None and moment < entry.last: return "older"
        status = "returned" if entry.removed else "alive"
        entry.role, entry.last, entry.seq = body["role"], moment, body["seq"]
        entry.upstream, entry.via, entry.state, entry.removed = body.get("upstream"), via, body["state"], False
        if status == "returned":
            cls.returned += 1
            await JournalService.append("peering:member-returned", { "node": entry.node, "role": entry.role,
                                                                     "at": network.now_ts(moment) })
        return status

    @classmethod
    async def sweep(cls) -> list[str]:
        limit = cls.limit()
        if limit is None or cls.now is None: return []
        removed = []
        for entry in cls.entries.values():
            if entry.removed or entry.reference is None: continue
            if (cls.now - entry.reference).total_seconds() > limit:
                entry.removed = True
                removed.append(entry.node)
        if removed:
            await JournalService.append("peering:members-inactive", { "nodes": sorted(removed),
                                                                      "after_seconds": int(limit),
                                                                      "at": network.now_ts(cls.now) })
        return removed

    @classmethod
    def load(cls, body: dict) -> bool:
        known = cls.loads.get(body["by"])
        if known is not None and known["boot"] == body["boot"] and known["seq"] >= body["seq"]: return False
        cls.loads[body["by"]] = { key: body[key] for key in ("available", "reason", "cpu", "ram", "seq", "boot",
                                                              "ts") }
        return True

    @classmethod
    def alive(cls, node: str) -> bool:
        if node == IdentityService.node_id(): return True
        entry = cls.entries.get(node)
        if entry is None or entry.last is None or entry.removed or cls.now is None: return False
        return (cls.now - entry.last).total_seconds() <= cls.window()

    @classmethod
    def available(cls, node: str) -> bool:
        load = cls.loads.get(node)
        entry = cls.entries.get(node)
        if load is not None and (entry is None or entry.last is None or load["ts"] >= network.now_ts(entry.last)):
            return load["available"]
        return bool((entry.state if entry else {}).get("available", True))

    @classmethod
    def status(cls, node: str) -> str:
        entry = cls.entries.get(node)
        if node == IdentityService.node_id(): return "self"
        if entry is None: return "unknown"
        if entry.removed: return "removed"
        if entry.last is None: return "unseen"
        if cls.alive(node): return "alive"
        upstream = entry.upstream
        if upstream and upstream != IdentityService.node_id() and not cls.alive(upstream): return "unreachable"
        return "down"

    @classmethod
    def active(cls, role: str | None = None) -> list[str]:
        return sorted(entry.node for entry in cls.entries.values()
                      if not entry.removed and (role is None or entry.role == role))

    @classmethod
    def living(cls, role: str | None = None) -> list[str]:
        return sorted(node for node in cls.active(role) if cls.alive(node))

    @classmethod
    def counts_for(cls, master: str) -> dict:
        counts = { "app": 0, "master": 0, "peer": 0 }
        for entry in cls.entries.values():
            if entry.upstream == master and cls.alive(entry.node) and entry.role in counts:
                counts[entry.role] += 1
        return counts

    @classmethod
    def masters(cls) -> list[Entry]:
        return [entry for entry in cls.entries.values() if entry.role == "master" and not entry.removed]

    @classmethod
    def network_height(cls, own: int) -> int:
        heights = [own] + [int(entry.state.get("height") or 0) for entry in cls.masters() if cls.alive(entry.node)]
        return max(heights)

    @classmethod
    def snapshot(cls) -> dict:
        roles = {}
        for entry in cls.entries.values():
            bucket = roles.setdefault(entry.role, { "active": 0, "alive": 0, "removed": 0 })
            if entry.removed: bucket["removed"] += 1
            else:
                bucket["active"] += 1
                if cls.alive(entry.node): bucket["alive"] += 1
        return {
            "clock": network.now_ts(cls.now) if cls.now else None, "interval": cls.interval,
            "tick": cls.tick_body["seq"] if cls.tick_body else None, "window": cls.window(),
            "inactive_hours": settings.inactive_hours, "roles": roles, "returned": cls.returned
        }
