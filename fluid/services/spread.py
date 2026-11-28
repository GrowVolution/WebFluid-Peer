from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import live, spread
from wf_peering.services import BindingService, IdentityService, JournalService, LocationService
from wf_peering.settings import settings
import asyncio, secrets, time

from ..utils.clock import Clock
from ..utils.store import ObjectStore


class SpreadService:
    cooldown: dict[str, float] = {}
    decisions: list = []
    _task: asyncio.Task | None = None

    @classmethod
    def reset(cls):
        cls.cooldown, cls.decisions = {}, []

    @classmethod
    def schedule(cls):
        if cls._task is not None and not cls._task.done(): return

        async def run():
            try: await cls.evaluate()
            except Exception as exc: log_factory.exception(exc, "[peering] Evaluating the assignment failed.")

        cls._task = asyncio.create_task(run())

    @classmethod
    async def candidates(cls, role: str) -> tuple[spread.Candidate, list]:
        from .capacity import CapacityService
        from .liveness import LivenessService
        own = IdentityService.node_id()
        members = await ObjectStore.membership()
        current = spread.Candidate(own, (members.get(own).url if members.get(own) else None),
                                   LocationService.current(), True, CapacityService.available(),
                                   LivenessService.counts_for(own)[role])
        others = []
        for entry in LivenessService.masters():
            member = members.get(entry.node)
            if member is None or member.revoked_at is not None or member.role != "master" or not member.url: continue
            counts = entry.state.get("counts") or {}
            others.append(spread.Candidate(entry.node, member.url, entry.state.get("location"),
                                           LivenessService.alive(entry.node), LivenessService.available(entry.node),
                                           int(counts.get(role) or 0)))
        return current, others

    @classmethod
    async def evaluate(cls) -> list[dict]:
        from ..master.hub import EventHubService
        from ..utils.network import NetworkService
        from .live import LiveService
        from .liveness import LivenessService
        if not settings.is_master: return []
        own = IdentityService.node_id()
        if await NetworkService.is_primary() and not any(LivenessService.alive(entry.node)
                                                         for entry in LivenessService.masters()):
            return []
        net = await BindingService.network()
        issued, shifts = [], {}
        now = time.monotonic()
        for session in EventHubService.participants():
            if session.role not in ("app", "peer") or session.location is None: continue
            if now - cls.cooldown.get(session.node, -1e9) < settings.redirect_cooldown: continue
            if not LivenessService.alive(session.node): continue
            current, others = await cls.candidates(session.role)
            current.occupancy += shifts.get((own, session.role), 0)
            for item in others: item.occupancy += shifts.get((item.node, session.role), 0)
            decision = spread.choose(session.location, current, others, settings.spread_tolerance_km)
            if decision.target is None: continue
            message = live.sign(IdentityService.signer, live.REDIRECT_CONTEXT, {
                "net": net, "to": session.node, "target": { "node": decision.target.node, "url": decision.target.url },
                "reason": decision.reason, "nonce": secrets.token_urlsafe(18), "ts": Clock.ts()
            })
            cls.cooldown[session.node] = now
            shifts[(own, session.role)] = shifts.get((own, session.role), 0) - 1
            shifts[(decision.target.node, session.role)] = shifts.get((decision.target.node, session.role), 0) + 1
            record = { "node": session.node, "role": session.role, "target": decision.target.node,
                       "reason": decision.reason, "distance_km": round(decision.distance or 0), "at": Clock.ts() }
            cls.decisions = (cls.decisions + [record])[-50:]
            await JournalService.append("peering:redirect", record)
            await LiveService.originate(message)
            issued.append(record)
        return issued
