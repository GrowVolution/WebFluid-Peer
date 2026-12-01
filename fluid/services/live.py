from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import live, network
from wf_peering.services import BindingService, IdentityService
from wf_peering.settings import settings
from dataclasses import dataclass
from types import SimpleNamespace
import asyncio, time

from ..utils.clock import Clock
from ..utils.store import ObjectStore


@dataclass(frozen=True)
class Origin:
    kind: str
    node: str | None = None
    role: str | None = None


SELF = Origin("self")


class LiveService:
    seen = live.Seen()
    routes: dict[str, str] = {}
    counters: dict[str, int] = {}
    _witness: asyncio.Task | None = None

    @classmethod
    def count(cls, key: str):
        cls.counters[key] = cls.counters.get(key, 0) + 1

    @classmethod
    def reset(cls):
        cls.seen, cls.routes, cls.counters = live.Seen(), {}, {}

    @classmethod
    async def verify(cls, msg) -> tuple[dict | None, str | None]:
        net = await BindingService.network()
        if net is None: return None, "NOT_BOUND"
        body, problem = live.check(msg, net, Clock.now())
        if problem: return None, problem
        from ..utils.network import NetworkService
        genesis = await BindingService.genesis()
        role = await NetworkService.role_of(body["by"], msg["key"])
        member = SimpleNamespace(role=role, revoked_at=None) if role else None
        problem = live.authorize(msg["t"], body, msg["key"], member, genesis["body"]["primary"]["key"])
        return (None, problem) if problem else (body, None)

    @classmethod
    async def accept(cls, msg, hops: int, origin: Origin) -> tuple[str, dict | None]:
        if type(hops) is not int or not 0 <= hops <= live.MAX_HOPS: return cls.refuse("TOO_MANY_HOPS"), None
        try: known = live.message_id(msg) in cls.seen
        except Exception: return cls.refuse("INVALID_OBJECT"), None
        if known:
            cls.count("duplicate")
            return "duplicate", None
        body, problem = await cls.verify(msg)
        if problem:
            if problem == "ROLE_NOT_ALLOWED" and isinstance(msg, dict) and msg.get("t") in network.PRIMARY_CONTEXTS:
                from .fallback import FallbackService
                await FallbackService.foreign(msg)
            return cls.refuse(problem), None
        if origin.kind in ("down", "http") and body["by"] != origin.node and origin.role != "master":
            return cls.refuse("RELAY_NOT_ALLOWED"), None
        if origin.kind == "up" and msg["t"] == live.HELLO_CONTEXT: return cls.refuse("UNEXPECTED_TYPE"), None
        if not cls.seen.add(live.message_id(msg), time.monotonic()):
            cls.count("duplicate")
            return "duplicate", body
        if origin.kind == "down" and body["by"] != origin.node: cls.routes[body["by"]] = origin.node
        cls.count("accepted")
        accepted = False
        try: accepted = await cls.deliver(msg, body, origin)
        except Exception as exc: log_factory.exception(exc, f"[peering] Handling {msg['t']} failed.")
        cls.forward(msg, body, hops + 1, origin, accepted)
        return "accepted", body

    @classmethod
    def refuse(cls, code: str) -> str:
        cls.count(f"refused:{code}")
        return code

    @classmethod
    async def originate(cls, msg: dict) -> str:
        status, _ = await cls.accept(msg, 0, SELF)
        return status

    @classmethod
    async def deliver(cls, msg: dict, body: dict, origin: Origin) -> bool:
        own, context = IdentityService.node_id(), msg["t"]
        mine = live.delivered_to(body, own, settings.role)
        if context == live.FALLBACK_TICK_CONTEXT:
            from .heartbeat import HeartbeatService
            return await HeartbeatService.on_fallback_tick(msg, body)
        if context == live.TICK_CONTEXT:
            from .heartbeat import HeartbeatService
            await HeartbeatService.on_tick(msg, body)
        elif context == live.ACK_CONTEXT and settings.is_master:
            from .liveness import LivenessService
            await LivenessService.ack(body, origin.node if origin.kind == "down" else None)
        elif context == live.LOAD_CONTEXT and settings.is_master:
            from .liveness import LivenessService
            LivenessService.load(body)
        elif context == live.REDIRECT_CONTEXT and mine and body["by"] != own:
            from .public_events import PublicEventService
            await PublicEventService.redirect(body)
        elif context == live.WORK_CONTEXT and mine:
            from .blocks import BlockWorkService
            await BlockWorkService.work(body)
        elif context == live.RESULT_CONTEXT and mine:
            from .blocks import BlockWorkService
            BlockWorkService.result(msg, body)
        return True

    @classmethod
    def forward(cls, msg: dict, body: dict, hops: int, origin: Origin, accepted: bool = True):
        from .public_events import PublicEventService
        from ..master.hub import EventHubService
        own, target = IdentityService.node_id(), body["to"]
        exclude = origin.node if origin.kind == "down" else None
        upward = origin.kind != "up"
        if target == live.EVERYONE:
            if msg["t"] == live.FALLBACK_TICK_CONTEXT:
                EventHubService.broadcast(msg, hops, None if accepted else ("master",), exclude)
            elif origin.kind in ("up", "self"): EventHubService.broadcast(msg, hops, None, exclude)
            return
        if target == live.MASTERS:
            EventHubService.broadcast(msg, hops, ("master",), exclude)
            if upward: PublicEventService.enqueue(msg, hops)
            return
        if target == own: return
        if EventHubService.connected(target):
            EventHubService.publish(target, msg, hops)
            return
        child = cls.routes.get(target)
        if child is not None and child != exclude and EventHubService.connected(child):
            EventHubService.publish(child, msg, hops)
            return
        if upward and PublicEventService.configured(): PublicEventService.enqueue(msg, hops)
        else: EventHubService.broadcast(msg, hops, ("master",), exclude)

    @classmethod
    async def store(cls, obj, origin: Origin) -> tuple[str | None, str]:
        source = f"live:{origin.node}" if origin.node else "live"
        oid, status = await ObjectStore.put(obj, source)
        if status == "ROLE_NOT_ALLOWED" and isinstance(obj, dict) and obj.get("t") in network.PRIMARY_CONTEXTS:
            from .fallback import FallbackService
            await FallbackService.foreign(obj)
        elif status == "stored" and obj.get("t") in network.RECORD_CONTEXTS:
            from .fallback import FallbackService
            await FallbackService.receive([obj], origin.node)
        if status == "stored" and isinstance(obj, dict) and obj.get("t") in network.BLOCK_CONTEXTS \
                and settings.is_master:
            cls.schedule_witness()
        return oid, status

    @classmethod
    def schedule_witness(cls):
        if cls._witness is not None and not cls._witness.done(): return

        async def run():
            from ..utils.chain import ChainService
            try: await ChainService.witness()
            except Exception as exc: log_factory.exception(exc, "[peering] Witnessing a pushed block failed.")

        cls._witness = asyncio.create_task(run())

    @classmethod
    def stored(cls, obj: dict, source: str):
        synced = source.startswith("master:") and isinstance(obj, dict) and obj.get("t") in network.POLICY_CONTEXTS
        posted = source.startswith("fallback") and isinstance(obj, dict) and obj.get("t") in network.RECORD_CONTEXTS
        if not (source == "self" or source.startswith("live") or synced or posted): return
        from .public_events import PublicEventService
        from ..master.hub import EventHubService
        sender = source.split(":", 1)[1] if ":" in source else None
        EventHubService.push(obj, sender)
        if sender is None or sender != PublicEventService.entry: PublicEventService.push(obj)
