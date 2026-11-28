from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import live
from wf_peering.protocol.spread import LoadState
from wf_peering.services import BindingService, IdentityService, JournalService
from wf_peering.settings import settings
from wf_peering.utils.capacity import CapacityProbe
import asyncio

from ..utils.clock import Clock


class CapacityService:
    state: LoadState = LoadState()
    probe: CapacityProbe | None = None
    announced: list = []
    _task: asyncio.Task | None = None

    @classmethod
    def configure(cls):
        cls.state = LoadState(settings.cpu_critical, settings.ram_critical)
        cls.announced = []

    @classmethod
    def available(cls) -> bool:
        return cls.state.available

    @classmethod
    def snapshot(cls) -> dict:
        return { "available": cls.state.available, "cpu": cls.state.cpu, "ram": cls.state.ram,
                 "cpu_critical": cls.state.cpu_limit, "ram_critical": cls.state.ram_limit,
                 "interval": settings.load_interval, "source": cls.probe.source if cls.probe else None,
                 "cpus": round(cls.probe.cpus, 2) if cls.probe else None, "seq": cls.state.seq }

    @classmethod
    async def observe(cls, cpu: int | None, ram: int | None) -> dict | None:
        reason = cls.state.update(cpu, ram)
        if reason is None: return None
        return await cls.announce(reason)

    @classmethod
    async def announce(cls, reason: str) -> dict | None:
        from .live import LiveService
        net = await BindingService.network()
        body = { "available": cls.state.available, "reason": reason, "cpu": cls.state.cpu, "ram": cls.state.ram,
                 "seq": cls.state.seq }
        await JournalService.append("peering:load", body)
        if net is None: return None
        message = live.sign(IdentityService.signer, live.LOAD_CONTEXT, dict(
            body, net=net, to=live.MASTERS, boot=IdentityService.boot_id, ts=Clock.ts()))
        cls.announced.append(message)
        cls.announced = cls.announced[-20:]
        await LiveService.originate(message)
        return message

    @classmethod
    async def _loop(cls):
        cls.probe = CapacityProbe()
        while True:
            try:
                cpu, ram = await asyncio.to_thread(cls.probe.sample)
                await cls.observe(cpu, ram)
            except asyncio.CancelledError: raise
            except Exception as exc: log_factory.exception(exc, "[peering] Measuring the load failed.")
            await asyncio.sleep(settings.load_interval)

    @classmethod
    def ensure(cls):
        if not settings.is_master: return
        if cls._task is None or cls._task.done(): cls._task = asyncio.create_task(cls._loop())

    @classmethod
    async def stop(cls):
        if cls._task is not None and not cls._task.done():
            cls._task.cancel()
            try: await cls._task
            except (asyncio.CancelledError, Exception): pass
        cls._task = None
