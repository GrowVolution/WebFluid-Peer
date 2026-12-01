from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import live, network
from wf_peering.protocol.election import Coordinator
from wf_peering.services import BindingService, IdentityService, JournalService, StateService
from wf_peering.settings import settings, NET_API
from wf_peering.utils.netclient import NetClient, NetError
import asyncio, time

from ..utils.clock import Clock
from ..utils.store import ObjectStore

CHECK_INTERVAL = 2
SAVE_INTERVAL = 30
MAX_OBJECTS = 64
MAX_KNOWN = 256
RESUME = 2

STATE_KEY = "fallback"
PATH = f"{NET_API}/fallback"
JOURNAL = { network.FALLBACK_CONTEXT: "peering:fallback-claimed", network.INCIDENT_CONTEXT: "peering:fallback-incident",
            network.STATS_CONTEXT: "peering:fallback-statement" }


class FallbackService:
    coordinator: Coordinator | None = None
    candidate: bool = True
    seq: int = 0
    failures: dict = {}
    _task: asyncio.Task | None = None
    _ticker: asyncio.Task | None = None
    _lock: asyncio.Lock | None = None
    _probe: asyncio.Task | None = None
    _last_probe: float = 0.0
    _saved: float = 0.0
    _loaded: float = 0.0

    @classmethod
    def _guard(cls) -> asyncio.Lock:
        if cls._lock is None: cls._lock = asyncio.Lock()
        return cls._lock

    @classmethod
    def configure(cls, config):
        cls.candidate = config.get("PEERING_FALLBACK_CANDIDATE", True) not in (False, 0, "0", "false", "False")

    @classmethod
    def reset(cls):
        cls.coordinator, cls.seq, cls.failures, cls._saved = None, 0, {}, 0.0

    @classmethod
    async def load(cls) -> Coordinator | None:
        genesis = await BindingService.genesis()
        if genesis is None: return None
        if cls.coordinator is None:
            coordinator = Coordinator(IdentityService.signer, genesis["body"])
            coordinator.restore(await StateService.get(STATE_KEY))
            cls.coordinator = coordinator
            await cls.align()
        return cls.coordinator

    @classmethod
    async def align(cls):
        from .liveness import LivenessService
        coordinator = cls.coordinator
        if coordinator is None or coordinator.outage is not None: return
        policy, _, _ = await ObjectStore.policy()
        members = await ObjectStore.membership()
        roster = [member.node for member in members.masters() if member.revoked_at is None]
        coordinator.align(policy, roster, LivenessService.active(), Clock.now())

    @classmethod
    async def stats(cls) -> dict:
        from .capacity import CapacityService
        from .liveness import LivenessService
        counts = LivenessService.counts_for(IdentityService.node_id())
        try: uptime = int((Clock.now() - network.parse_ts(IdentityService.started_at)).total_seconds())
        except ValueError: uptime = 0
        return { "peers": min(counts["peer"], 10 ** 6), "apps": min(counts["app"], 10 ** 6),
                 "cpu": CapacityService.state.cpu, "ram": CapacityService.state.ram, "uptime": max(0, uptime),
                 "available": CapacityService.available() and cls.candidate }

    @classmethod
    async def run(cls, produce) -> list:
        coordinator = cls.coordinator
        if coordinator is None: return []
        async with cls._guard():
            coordinator.stats = await cls.stats()
            actions = produce(coordinator)
            await cls.perform(actions)
        return actions

    @classmethod
    async def perform(cls, actions: list):
        from .public_events import PublicEventService
        for action in actions:
            kind = action[0]
            if kind == "record":
                oid, status = await ObjectStore.put(action[1], "self")
                body = action[1]["body"]
                await JournalService.append(JOURNAL[action[1]["t"]], {
                    "id": oid, "status": status, "round": body["round"], "kind": body.get("kind"),
                    "reason": body.get("reason"), "subject": body.get("subject")
                })
            elif kind == "send":
                for node in action[2]: asyncio.get_running_loop().create_task(cls.deliver(node, action[1]))
            elif kind == "start": cls.start()
            elif kind == "stop": await cls.halt()
            elif kind == "follow": await PublicEventService.follow(action[1])
        if actions: await cls.save(True)

    @classmethod
    async def deliver(cls, node: str, objects: list):
        members = await ObjectStore.membership()
        member = members.get(node) if members else None
        if member is None or not member.url or member.role != "master": return
        for start in range(0, len(objects), MAX_OBJECTS):
            part = objects[start:start + MAX_OBJECTS]
            try: status, data = await NetClient.send(member.url, node, PATH, { "objects": part })
            except NetError as exc:
                cls.failures[node] = { "error": exc.code, "at": Clock.ts() }
                return
            except Exception as exc:
                log_factory.exception(exc, "[peering] Delivering fallback records failed.")
                return
            if status != 200 or not isinstance(data, dict):
                cls.failures[node] = { "error": f"HTTP_{status}", "at": Clock.ts() }
                return
            cls.failures.pop(node, None)
            results = data.get("results") if isinstance(data.get("results"), list) else []
            if cls.coordinator is not None:
                for obj, result in zip(part, results):
                    if isinstance(result, dict) and result.get("id") == network.object_id(obj) \
                            and result.get("status") in ("stored", "duplicate"):
                        cls.coordinator.delivered_to(network.object_id(obj), node)
            known = data.get("known") if isinstance(data.get("known"), list) else []
            if known: await cls.receive([item for item in known[:MAX_KNOWN] if isinstance(item, dict)
                                         and item.get("t") in network.RECORD_CONTEXTS], node)

    @classmethod
    async def receive(cls, objects: list, sender: str | None) -> list[dict]:
        results = []
        for obj in objects:
            oid, status = await ObjectStore.put(obj, f"fallback:{sender}" if sender else "fallback")
            results.append({ "id": oid, "status": status })
            if status not in ("stored", "duplicate") or obj.get("t") not in network.RECORD_CONTEXTS: continue
            if cls.coordinator is None: continue
            await cls.run(lambda coordinator, item=obj: coordinator.receive(item, Clock.now(), sender))
        return results

    @classmethod
    def known(cls) -> list[dict]:
        return cls.coordinator.round_objects()[-MAX_KNOWN:] if cls.coordinator is not None else []

    @classmethod
    async def primary_tick(cls, msg: dict):
        if cls.coordinator is None: return
        outage = cls.coordinator.outage
        await cls.run(lambda coordinator: coordinator.primary_tick(msg, Clock.now()))
        if outage is not None and cls.coordinator.outage is None:
            records = [obj for obj in cls.coordinator.records.values()
                       if obj["body"]["round"]["anchor"] == outage["anchor"]]
            asyncio.get_running_loop().create_task(cls.deliver(cls.coordinator.primary, records))
        if cls.coordinator.outage is None: await cls.align()
        async with cls._guard():
            await cls.save(True)

    @classmethod
    async def fallback_tick(cls, msg: dict) -> bool:
        if cls.coordinator is None: return False
        verdict = []

        def produce(coordinator: Coordinator) -> list:
            actions, accepted = coordinator.fallback_tick(msg, Clock.now())
            verdict.append(accepted)
            return actions

        await cls.run(produce)
        return bool(verdict and verdict[0])

    @classmethod
    async def foreign(cls, obj: dict):
        if cls.coordinator is None or cls.coordinator.outage is None: return
        await cls.run(lambda coordinator: coordinator.signed_by_fallback(obj, Clock.now()))

    @staticmethod
    async def anchored() -> frozenset:
        found = set()
        for item in await ObjectStore.objects(network.BLOCK_CONTEXT):
            found.update(item["body"].get("records") or [])
        return frozenset(found)

    @staticmethod
    def primary_lost(coordinator: Coordinator) -> bool:
        from .liveness import ALIVE_TICKS
        config, last = coordinator.config, coordinator.config["last"]
        if coordinator.outage is not None: return True
        if config["fallback"] is None or coordinator.own not in config["roster"]: return False
        if last is None: return True
        body = last["body"]
        return (Clock.now() - network.parse_ts(body["ts"])).total_seconds() > ALIVE_TICKS * body["interval"]

    @classmethod
    async def probe_primary(cls, coordinator):
        from .live import LiveService, Origin
        try: data = await NetClient.get(coordinator.genesis["primary"]["url"], f"{NET_API}/clock", 8192)
        except NetError: return
        tick = data.get("tick") if isinstance(data, dict) else None
        if not isinstance(tick, dict) or tick.get("t") != live.TICK_CONTEXT: return
        if coordinator.outage is not None:
            await LiveService.accept(tick, 0, Origin("up", coordinator.primary, "master"))
            return
        body, _ = await LiveService.verify(tick)
        if body is not None: await cls.run(lambda item: item.primary_tick(tick, Clock.now()))

    @classmethod
    async def check(cls) -> list:
        coordinator = cls.coordinator
        if coordinator is None: return []
        if cls.primary_lost(coordinator) and time.monotonic() - cls._last_probe >= settings.net_interval:
            if cls._probe is None or cls._probe.done():
                cls._last_probe = time.monotonic()
                cls._probe = asyncio.create_task(cls.probe_primary(coordinator))
        idle = cls._ticker is None or cls._ticker.done()
        resumed = time.monotonic() - cls._loaded >= RESUME * settings.net_interval
        if coordinator.outage and coordinator.outage["state"] == "fallback" and idle and resumed: cls.start()
        anchored = await cls.anchored() if coordinator.sealing is not None else frozenset()
        actions = await cls.run(lambda item: item.check(Clock.now(), anchored))
        await cls.save()
        return actions

    @classmethod
    async def save(cls, force: bool = False):
        if cls.coordinator is None: return
        if not force and time.monotonic() - cls._saved < SAVE_INTERVAL: return
        cls._saved = time.monotonic()
        await StateService.set(STATE_KEY, cls.coordinator.export())

    @classmethod
    async def tick(cls) -> dict | None:
        from .live import LiveService
        coordinator = cls.coordinator
        outage = coordinator.outage if coordinator is not None else None
        if outage is None or outage["state"] != "fallback": return None
        cls.seq += 1
        message = live.sign(IdentityService.signer, live.FALLBACK_TICK_CONTEXT, {
            "net": coordinator.net, "to": live.EVERYONE, "seq": cls.seq, "boot": IdentityService.boot_id,
            "interval": outage["last"]["body"]["interval"], "round": { "anchor": outage["anchor"], "n": outage["n"] },
            "claim": outage["claim"], "policy": coordinator.config["policy"]["id"], "ts": Clock.ts()
        })
        await LiveService.originate(message)
        return message

    @classmethod
    async def _beat(cls):
        while True:
            try:
                if await cls.tick() is None: return
            except asyncio.CancelledError: raise
            except Exception as exc: log_factory.exception(exc, "[peering] The fallback clock failed.")
            outage = (cls.coordinator.outage or {}) if cls.coordinator else {}
            await asyncio.sleep(((outage.get("last") or {}).get("body") or {}).get("interval") or settings.net_interval)

    @classmethod
    def start(cls):
        from .public_events import PublicEventService
        PublicEventService.suspend(True)
        if cls._ticker is None or cls._ticker.done(): cls._ticker = asyncio.get_running_loop().create_task(cls._beat())

    @classmethod
    async def halt(cls):
        from .public_events import PublicEventService
        if cls._ticker is not None and not cls._ticker.done():
            cls._ticker.cancel()
            try: await cls._ticker
            except (asyncio.CancelledError, Exception): pass
        cls._ticker = None
        PublicEventService.suspend(False)

    @classmethod
    async def _loop(cls):
        while True:
            await asyncio.sleep(CHECK_INTERVAL)
            try:
                if cls.coordinator is None: await cls.load()
                await cls.check()
            except asyncio.CancelledError: raise
            except Exception as exc: log_factory.exception(exc, "[peering] The fallback check failed.")

    @classmethod
    async def ensure(cls):
        from ..utils.network import NetworkService
        if not settings.is_master or await NetworkService.is_primary(): return
        await cls.load()
        cls._loaded = time.monotonic()
        if cls._task is None or cls._task.done(): cls._task = asyncio.get_running_loop().create_task(cls._loop())

    @classmethod
    async def stop(cls):
        for task in (cls._task, cls._ticker, cls._probe):
            if task is not None and not task.done():
                task.cancel()
                try: await task
                except (asyncio.CancelledError, Exception): pass
        cls._task, cls._ticker, cls._probe = None, None, None
        await cls.halt()
        if cls.coordinator is not None: await cls.save(True)

    @classmethod
    def snapshot(cls) -> dict:
        coordinator = cls.coordinator
        if coordinator is None: return { "enabled": False }
        config = coordinator.config
        last = config["last"]["body"] if config["last"] else None
        return {
            "enabled": True, "candidate": cls.candidate, "settings": config["fallback"],
            "policy": (config["policy"] or {}).get("id"), "roster": len(config["roster"]),
            "last_tick": None if last is None else { key: last[key] for key in ("seq", "boot", "ts", "interval") },
            "outage": coordinator.summary(), "ticking": cls._ticker is not None and not cls._ticker.done(),
            "sealing": None if coordinator.sealing is None else { key: coordinator.sealing[key] for key in (
                "anchor", "returned_at", "deadline", "reported") },
            "history": coordinator.history[-5:], "failures": dict(cls.failures)
        }
