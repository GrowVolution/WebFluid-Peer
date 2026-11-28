from webfluid.core.ext import db
from webfluid.utils.logging import factory as log_factory
from sqlalchemy import select, func
from wf_peering.protocol import live, network
from wf_peering.services import BindingService, IdentityService, LocationService
from wf_peering.settings import settings
import asyncio, time

from ..models import NetObject, NetSource
from ..utils.clock import Clock
from ..utils.store import ObjectStore


class HeartbeatService:
    seq: int = 0
    last: dict | None = None
    received: float | None = None
    _task: asyncio.Task | None = None
    _synced: float = 0.0

    @classmethod
    def path(cls) -> str:
        if settings.is_master and cls._task is not None and not cls._task.done(): return "clock"
        if cls.received is None: return "waiting"
        interval = (cls.last or {}).get("interval") or settings.net_interval
        return "ok" if time.monotonic() - cls.received <= 3 * interval + 2 else "primary-lost"

    @staticmethod
    async def height() -> int:
        async with db.async_executor(model=NetObject) as e:
            result = await e.exec(select(func.max(NetObject.seq)).where(NetObject.type == "block"), scalars=False)
            return result.scalar() or 0

    @staticmethod
    async def cursor() -> int:
        binding = await BindingService.get()
        node = ((binding or {}).get("entry") or {}).get("node")
        if not node: return 0
        async with db.async_executor(model=NetSource) as e:
            result = await e.exec(select(NetSource.cursor).where(NetSource.node == node))
            return result.first() or 0

    @classmethod
    async def state(cls) -> dict:
        if settings.is_peer: return { "cursor": await cls.cursor(), "height": await cls.height() }
        from .capacity import CapacityService
        from .liveness import LivenessService
        return {
            "available": CapacityService.available(), "cpu": CapacityService.state.cpu,
            "ram": CapacityService.state.ram, "location": LocationService.current(),
            "counts": LivenessService.counts_for(IdentityService.node_id()), "height": await cls.height(),
            "objects": await ObjectStore.last_cursor()
        }

    @classmethod
    async def on_tick(cls, msg: dict, body: dict):
        from .live import LiveService
        if settings.is_master:
            from .liveness import LivenessService
            primary = body["by"] == IdentityService.node_id()
            members = await ObjectStore.membership() if primary else None
            if not await LivenessService.observe_tick(msg, body, members): return
        elif cls.last is not None and cls.last["boot"] == body["boot"] and cls.last["seq"] >= body["seq"]: return
        cls.last, cls.received = body, time.monotonic()
        binding = await BindingService.get()
        genesis = binding["genesis"]["body"]["primary"]
        upstream = None if genesis["node"] == IdentityService.node_id() else (binding.get("entry") or {}).get("node")
        ack = live.sign(IdentityService.signer, live.ACK_CONTEXT, {
            "net": binding["net"], "to": live.MASTERS if settings.is_master else genesis["node"],
            "tick": network.object_id(msg), "seq": body["seq"], "role": settings.role, "upstream": upstream,
            "state": await cls.state(), "ts": Clock.ts()
        })
        await LiveService.originate(ack)
        if settings.is_master:
            from .spread import SpreadService
            SpreadService.schedule()

    @classmethod
    async def beat(cls) -> dict | None:
        from ..utils.network import NetworkService
        from .live import LiveService
        if not await NetworkService.is_primary(): return None
        net = await BindingService.network()
        cls.seq += 1
        tick = live.sign(IdentityService.signer, live.TICK_CONTEXT, {
            "net": net, "to": live.EVERYONE, "seq": cls.seq, "boot": IdentityService.boot_id,
            "interval": settings.net_interval, "ts": Clock.ts()
        })
        await LiveService.originate(tick)
        return tick

    @classmethod
    async def _clock(cls):
        cls._synced = time.monotonic()
        while True:
            try:
                await cls.beat()
                if time.monotonic() - cls._synced >= settings.sync_interval:
                    cls._synced = time.monotonic()
                    from ..utils.link import UpstreamLink
                    await UpstreamLink.sync()
            except asyncio.CancelledError: raise
            except Exception as exc: log_factory.exception(exc, "[peering] The network clock failed.")
            await asyncio.sleep(settings.net_interval)

    @classmethod
    def ensure(cls):
        if cls._task is None or cls._task.done(): cls._task = asyncio.create_task(cls._clock())

    @classmethod
    async def stop(cls):
        if cls._task is not None and not cls._task.done():
            cls._task.cancel()
            try: await cls._task
            except (asyncio.CancelledError, Exception): pass
        cls._task = None
