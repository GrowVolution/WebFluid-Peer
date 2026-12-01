from wf_peering import NodeRole, __version__
from wf_peering.services import BindingService, JournalService, LocationService
from wf_peering.settings import settings
from webfluid.utils.logging import factory as log_factory
import asyncio

LOCATE_WAIT = 5


class NetRole(NodeRole):
    shared_jobs = ("startup", "heartbeat", "activity", "retention")

    def __init__(self, topology, version: str | None = None, policy: dict | None = None, name: str = "webfluid",
                 retention_days: int = 90):
        self.topology = topology
        self.name = topology.role
        self.serves_ui = topology.role == "master"
        self.software = f"peering-app/{version or '0'} wf-peering/{__version__}"
        self.policy = policy
        self.network_name = name
        self.retention_days = retention_days

    async def startup(self) -> None:
        from .legacy import LegacyMigration
        from .network import NetworkService
        await JournalService.append("peering:node-role", { "role": self.topology.label,
                                                          "upstream": self.topology.upstream })
        await LegacyMigration.run()
        if not self.topology.primary and settings.references:
            log_factory.warning("[peering] PEERING_TRUSTED_REFERENCES is ignored on this node: only the primary "
                                "master's signed reference set applies in the network.")
            await JournalService.append("peering:references-ignored", { "configured": len(settings.references) })
        task = LocationService.start()
        if task is not None:
            try: await asyncio.wait_for(asyncio.shield(task), LOCATE_WAIT)
            except asyncio.TimeoutError: pass
        if self.topology.role == "master":
            binding = await NetworkService.ensure(self.network_name, self.policy)
            if binding is not None:
                await NetworkService.maintain_policy(self.policy)
                from .operator import OperatorService
                await OperatorService.maintain()
        await self.heartbeat()

    async def heartbeat(self) -> None:
        from ..services import BlockWorkService, CapacityService, FallbackService, HeartbeatService, PublicEventService
        from .network import NetworkService
        await FallbackService.ensure()
        PublicEventService.ensure()
        CapacityService.ensure()
        if self.topology.role == "master" and await NetworkService.is_primary():
            HeartbeatService.ensure()
            BlockWorkService.ensure()

    async def stop(self) -> None:
        from ..services import BlockWorkService, CapacityService, FallbackService, HeartbeatService, PublicEventService
        await FallbackService.stop()
        await PublicEventService.stop()
        await HeartbeatService.stop()
        await BlockWorkService.stop()
        await CapacityService.stop()

    async def retention(self) -> None:
        from .apps import AppRegistry
        from .network import NetworkService
        from .operator import OperatorService
        await NetworkService.prune_nonces()
        if await BindingService.network():
            await AppRegistry.retention(self.retention_days)
            await OperatorService.retention()

    async def status(self) -> dict:
        from ..master.hub import EventHubService
        from ..services import BlockWorkService, CapacityService, FallbackService, LivenessService, PublicEventService, \
            SpreadService
        binding = await BindingService.get()
        location = LocationService.snapshot()
        if self.topology.role != "master": location = { "known": location["location"] is not None,
                                                        "source": location["source"], "error": location["error"] }
        live = { "link": PublicEventService.snapshot() if self.topology.upstream else None, "location": location }
        if self.topology.role == "peer":
            from ..services import HeartbeatService
            live["height"] = await HeartbeatService.height()
        if self.topology.role == "master":
            live.update(fallback=FallbackService.snapshot(), hub=EventHubService.snapshot(),
                        liveness=LivenessService.snapshot(),
                        capacity=CapacityService.snapshot(), work=BlockWorkService.snapshot(),
                        redirects=SpreadService.decisions[-10:])
        return {
            "topology": self.topology.label,
            "upstream": self.topology.upstream,
            "network": (binding or {}).get("net"),
            "anchor": (binding or {}).get("anchor"),
            "link": PublicEventService.snapshot() if self.topology.upstream else None,
            "live": live
        }

    async def checkpoint_basis(self, day, moment):
        return 0, "stale", { "status": "none" }
