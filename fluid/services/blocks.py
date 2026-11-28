from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import chain, live, network
from wf_peering.services import BindingService, IdentityService
from wf_peering.settings import settings
from dataclasses import dataclass, field
import asyncio, hashlib

from ..utils.clock import Clock
from ..utils.store import ObjectStore

ATTEMPTS = 3
FLAG_LIMIT = 3


@dataclass
class Job:
    job: str
    worker: str
    ids: list
    events: list
    future: asyncio.Future
    started: str = field(default_factory=Clock.ts)


class BlockWorkService:
    jobs: dict[str, Job] = {}
    assigned: dict[str, int] = {}
    flagged: dict[str, int] = {}
    history: list = []
    counters: dict[str, int] = {}
    _task: asyncio.Task | None = None

    @classmethod
    def reset(cls):
        cls.jobs, cls.assigned, cls.flagged, cls.history, cls.counters = {}, {}, {}, [], {}

    @classmethod
    def count(cls, key: str):
        cls.counters[key] = cls.counters.get(key, 0) + 1

    @staticmethod
    async def verify(events: list) -> dict:
        verdicts, keys = {}, set()
        net = await BindingService.network()
        for item in events:
            identifier = network.object_id(item)
            body = item.get("body") if isinstance(item, dict) and isinstance(item.get("body"), dict) else {}
            keys_of = await ObjectStore.app_keys(body.get("app")) if network.valid_app(body.get("app")) else None
            payload, problem = chain.check_event(item, net, lambda app: keys_of.keys if keys_of else None)
            key = (payload or {}).get("key")
            if problem is None and key is not None:
                if key in keys: problem = "KEY_REPEATED"
                keys.add(key)
            verdicts[identifier] = (problem is None, problem)
        return verdicts

    @classmethod
    def pick(cls, tried: set) -> str | None:
        from .capacity import CapacityService
        from .liveness import LivenessService
        own = IdentityService.node_id()
        peers = [node for node in LivenessService.living("peer")
                 if node not in tried and cls.flagged.get(node, 0) < FLAG_LIMIT]
        if peers: return min(peers, key=lambda node: (cls.assigned.get(node, 0), node))
        masters = [node for node in LivenessService.living("master")
                   if node not in tried and LivenessService.available(node) and cls.flagged.get(node, 0) < FLAG_LIMIT]
        if own not in tried and CapacityService.available(): masters.append(own)
        if not masters: return None
        return min(masters, key=lambda node: (cls.assigned.get(node, 0), node != own, node))

    @classmethod
    async def delegate(cls, net: str, height: int, prev: str, events: list) -> tuple[dict, str]:
        from .live import LiveService
        own = IdentityService.node_id()
        identifier = live.job_id(net, height, prev, events)
        ids = [network.object_id(item) for item in events]
        tried = set()
        for _ in range(ATTEMPTS):
            worker = cls.pick(tried)
            if worker is None or worker == own: break
            tried.add(worker)
            cls.assigned[worker] = cls.assigned.get(worker, 0) + 1
            future = asyncio.get_running_loop().create_future()
            cls.jobs[identifier] = Job(identifier, worker, ids, events, future)
            message = live.sign(IdentityService.signer, live.WORK_CONTEXT, {
                "net": net, "to": worker, "job": identifier, "height": height, "prev": prev, "events": events,
                "ts": Clock.ts()
            })
            try:
                await LiveService.originate(message)
                verdicts = await asyncio.wait_for(future, settings.work_timeout)
            except asyncio.TimeoutError:
                cls.count("timeout")
                continue
            finally: cls.jobs.pop(identifier, None)
            if verdicts is not None: return verdicts, worker
        cls.assigned[own] = cls.assigned.get(own, 0) + 1
        return await cls.verify(events), own

    @classmethod
    async def round(cls) -> dict | None:
        from ..utils.chain import ChainService
        candidate = await ChainService.candidate()
        if candidate is None: return None
        events = candidate["events"]
        slices = [events[index:index + live.MAX_WORK_EVENTS] for index in range(0, len(events), live.MAX_WORK_EVENTS)]
        outcomes = await asyncio.gather(*(cls.delegate(candidate["net"], candidate["height"], candidate["prev"], part)
                                          for part in slices))
        verdicts = {}
        for found, _ in outcomes: verdicts.update(found)
        block = await ChainService.seal(candidate, verdicts)
        workers = sorted({ worker for _, worker in outcomes })
        cls.history = (cls.history + [{ "height": candidate["height"], "events": len(events), "workers": workers,
                                        "sealed": block is not None, "at": Clock.ts() }])[-50:]
        return block

    @classmethod
    def result(cls, msg: dict, body: dict) -> str:
        job = cls.jobs.get(body["job"])
        if job is None:
            cls.count("late")
            return "UNKNOWN_JOB"
        if body["by"] != job.worker:
            cls.count("foreign")
            return "NOT_ASSIGNED"
        if [item["event"] for item in body["verdicts"]] != job.ids or body["root"] != chain.block_root(job.ids):
            cls.flag(job.worker)
            if not job.future.done(): job.future.set_result(None)
            return "RESULT_MISMATCH"
        asyncio.get_running_loop().create_task(cls.check(msg, body, job))
        return "accepted"

    @classmethod
    async def check(cls, msg: dict, body: dict, job: Job):
        try:
            claimed = { item["event"]: (item["ok"], item["reason"]) for item in body["verdicts"] }
            index = int(hashlib.sha256(live.message_id(msg).encode()).hexdigest(), 16) % len(job.ids)
            refused = [item for item in job.events if not claimed[network.object_id(item)][0]]
            sample = job.events[index]
            local = await cls.verify(refused + ([sample] if claimed[job.ids[index]][0] else []))
            if claimed[job.ids[index]][0] and not local[job.ids[index]][0]:
                cls.flag(job.worker)
                verdicts = None
            else:
                verdicts = {}
                for event in job.ids:
                    if claimed[event][0]: verdicts[event] = (True, None)
                    else:
                        verdicts[event] = local[event]
                        if local[event][0] and claimed[event][1] != "UNKNOWN_APP": cls.flag(job.worker)
                cls.count("accepted")
        except Exception as exc:
            log_factory.exception(exc, "[peering] Checking a delegated result failed.")
            verdicts = None
        if not job.future.done(): job.future.set_result(verdicts)

    @classmethod
    def flag(cls, node: str):
        cls.flagged[node] = cls.flagged.get(node, 0) + 1
        cls.count("flagged")

    @classmethod
    async def work(cls, body: dict) -> dict | None:
        from .live import LiveService
        genesis = await BindingService.genesis()
        if genesis is None or body["by"] != genesis["body"]["primary"]["node"]: return None
        verdicts = await cls.verify(body["events"])
        ids = [network.object_id(item) for item in body["events"]]
        result = live.sign(IdentityService.signer, live.RESULT_CONTEXT, {
            "net": body["net"], "to": body["by"], "job": body["job"], "root": chain.block_root(ids),
            "verdicts": [{ "event": identifier, "ok": verdicts[identifier][0], "reason": verdicts[identifier][1] }
                         for identifier in ids],
            "ts": Clock.ts()
        })
        cls.count("worked")
        await LiveService.originate(result)
        return result

    @classmethod
    async def _loop(cls):
        from ..utils.network import NetworkService
        while True:
            await asyncio.sleep(settings.block_interval)
            try:
                if await NetworkService.is_primary(): await cls.round()
            except asyncio.CancelledError: raise
            except Exception as exc: log_factory.exception(exc, "[peering] Closing a block failed.")

    @classmethod
    def ensure(cls):
        if cls._task is None or cls._task.done(): cls._task = asyncio.create_task(cls._loop())

    @classmethod
    async def stop(cls):
        if cls._task is not None and not cls._task.done():
            cls._task.cancel()
            try: await cls._task
            except (asyncio.CancelledError, Exception): pass
        cls._task = None

    @classmethod
    def snapshot(cls) -> dict:
        return { "outstanding": len(cls.jobs), "assigned": dict(cls.assigned), "flagged": dict(cls.flagged),
                 "counters": dict(cls.counters), "recent": cls.history[-5:] }
