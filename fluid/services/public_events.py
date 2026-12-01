from webfluid.utils.logging import factory as log_factory
from wf_peering.exceptions import CheckError
from wf_peering.protocol import live
from wf_peering.services import BindingService, IdentityService, JournalService, LocationService
from wf_peering.settings import settings, NET_API
from wf_peering.utils.livesocket import Backoff, LiveError, LiveSocket
from wf_peering.utils.netclient import NetClient, NetError
from collections import deque
import asyncio, httpx2, secrets, time

from ..exceptions import NetFailure
from ..utils.clock import Clock
from .live import LiveService, Origin

FATAL = ("NETWORK_MISMATCH", "SELF_JOIN", "REVOKED", "ROLE_CHANGE_NOT_ALLOWED", "ANCHORED_WITHOUT_GENESIS")
OUTBOX = 2048
STABLE = 60
OVERRIDE_FAILURES = 3


class PublicEventService:
    status: dict = { "state": "idle" }
    override: dict | None = None
    suspended: bool = False
    socket: LiveSocket | None = None
    session: str | None = None
    entry: str | None = None
    _client: httpx2.AsyncClient | None = None
    _task: asyncio.Task | None = None
    _outbox: deque = deque(maxlen=OUTBOX)
    _wake: asyncio.Event | None = None
    _switch: asyncio.Event | None = None
    _redirected: float = -1e9
    _failures: int = 0
    _dropped: int = 0

    @classmethod
    def configured(cls) -> str | None:
        from ..utils.network import NetworkService
        topology = NetworkService.topology
        return topology.upstream if topology is not None else None

    @classmethod
    def target(cls) -> str | None:
        return cls.override["url"] if cls.override else cls.configured()

    @classmethod
    def upstream(cls) -> str | None:
        return cls.entry if cls.session else None

    @classmethod
    def snapshot(cls) -> dict:
        from .heartbeat import HeartbeatService
        return dict(cls.status, target=cls.target(), configured=cls.configured(), override=cls.override,
                    entry=cls.entry, connected=cls.session is not None, path=HeartbeatService.path(),
                    outbox=len(cls._outbox), dropped=cls._dropped, suspended=cls.suspended)

    @classmethod
    def suspend(cls, value: bool):
        if cls.suspended == value: return
        cls.suspended = value
        if cls._switch is not None: cls._switch.set()
        if cls._wake is not None: cls._wake.set()

    @classmethod
    async def follow(cls, node: str | None):
        from ..utils.store import ObjectStore
        if node is None or node == IdentityService.node_id():
            if cls.override is not None and cls.override.get("reason") == "fallback":
                await JournalService.append("peering:fallback-unfollowed", { "target": cls.override })
                cls.override = None
                if cls._switch is not None: cls._switch.set()
            return
        if not settings.is_master or cls.configured() is None: return
        genesis = await BindingService.genesis()
        members = await ObjectStore.membership()
        member = members.get(node) if members else None
        if genesis is None or member is None or member.role != "master" or not member.url: return
        orphaned = cls.configured() == genesis["body"]["primary"]["url"] or cls.status.get("state") != "live"
        if not orphaned or (cls.override or {}).get("node") == node: return
        cls.override = { "node": node, "url": member.url, "reason": "fallback", "since": Clock.ts() }
        await JournalService.append("peering:fallback-followed", { "target": cls.override })
        if cls._switch is not None: cls._switch.set()

    @classmethod
    def _signal(cls):
        if cls._wake is not None: cls._wake.set()

    @classmethod
    def enqueue(cls, msg: dict, hops: int):
        if cls.configured() is None: return
        if len(cls._outbox) == cls._outbox.maxlen: cls._dropped += 1
        cls._outbox.append(("message", { "hops": hops, "message": msg }))
        cls._signal()

    @classmethod
    def push(cls, obj: dict):
        if cls.configured() is None: return
        if len(cls._outbox) == cls._outbox.maxlen: cls._dropped += 1
        cls._outbox.append(("object", obj))
        cls._signal()

    @classmethod
    def client(cls) -> httpx2.AsyncClient:
        if cls._client is None or cls._client.is_closed: cls._client = LiveSocket.client()
        return cls._client

    @classmethod
    def ensure(cls):
        if cls.configured() is None: return
        if cls._task is None or cls._task.done(): cls._task = asyncio.create_task(cls._loop())

    @classmethod
    async def stop(cls):
        if cls._task is not None and not cls._task.done():
            cls._task.cancel()
            try: await cls._task
            except (asyncio.CancelledError, Exception): pass
        cls._task = None
        if cls._client is not None: await cls._client.aclose()
        cls._client, cls.session, cls.socket = None, None, None

    @classmethod
    async def _loop(cls):
        backoff = Backoff(1.0, settings.reconnect_max)
        cls._wake, cls._switch = asyncio.Event(), asyncio.Event()
        while True:
            if cls.suspended:
                cls.status = dict(cls.status, state="suspended", error=None)
                cls._wake.clear()
                try: await asyncio.wait_for(cls._wake.wait(), 1.0)
                except asyncio.TimeoutError: pass
                continue
            started, delay = time.monotonic(), None
            try:
                await cls._session()
                delay = 0.0
            except asyncio.CancelledError: raise
            except (NetError, NetFailure, LiveError, CheckError) as exc:
                code = exc.code
                cls.status = dict(cls.status, state="rejected" if code in FATAL else "retrying", error=code,
                                  since=Clock.ts())
                if code in FATAL: delay = 600.0
            except BaseExceptionGroup as group:
                cls.status = dict(cls.status, state="retrying", error=type(group.exceptions[0]).__name__,
                                  since=Clock.ts())
            except Exception as exc:
                log_factory.exception(exc, "[peering] The live link failed.")
                cls.status = dict(cls.status, state="retrying", error=type(exc).__name__, since=Clock.ts())
            finally:
                cls.session, cls.socket = None, None
            if time.monotonic() - started >= STABLE: backoff.reset()
            if cls.override is not None and delay != 0.0 and cls.override.get("reason") != "fallback":
                cls._failures += 1
                if cls._failures >= OVERRIDE_FAILURES: await cls.fallback("TARGET_UNREACHABLE")
            if delay is None: delay = backoff.next()
            cls.status = dict(cls.status, retry_in=round(delay, 2))
            if delay: await asyncio.sleep(delay)

    @classmethod
    async def _join(cls, target: str):
        from ..utils.link import UpstreamLink
        binding = await BindingService.get()
        entry = (binding or {}).get("entry") or {}
        if binding is None or not binding.get("admission") or entry.get("url") != target \
                or UpstreamLink.status.get("state") not in ("joined", "synced"):
            await UpstreamLink.join(target)
        binding = await BindingService.get()
        return binding["entry"]["node"]

    @classmethod
    async def hello(cls, socket: LiveSocket, entry: str) -> dict:
        net = await BindingService.network()
        hello = live.sign(IdentityService.signer, live.HELLO_CONTEXT, {
            "net": net, "to": entry, "role": settings.role, "nonce": secrets.token_urlsafe(18),
            "boot": IdentityService.boot_id, "location": LocationService.current(), "ts": Clock.ts()
        })
        answer = await socket.query("peering:live:hello", { "hello": hello })
        if not isinstance(answer, dict) or answer.get("error"):
            raise LiveError(str((answer or {}).get("error") or "HELLO_FAILED"))
        if answer.get("node") != entry or answer.get("net") != net: raise LiveError("HELLO_MISMATCH")
        if not isinstance(answer.get("session"), str) or not isinstance(answer.get("channel"), str) \
                or not answer["channel"].startswith("peering:live:"):
            raise LiveError("HELLO_INVALID")
        return answer

    @classmethod
    async def _session(cls):
        target = cls.target()
        cls.status = dict(cls.status, state="joining", error=None)
        entry = await cls._join(target)
        async with LiveSocket.connect(cls.client(), target) as socket:
            answer = await cls.hello(socket, entry)
            await socket.subscribe(answer["channel"])
            cls.socket, cls.session, cls.entry = socket, answer["session"], entry
            cls._failures = 0
            cls._switch.clear()
            cls.status = dict(cls.status, state="catching-up", connected_at=Clock.ts(), error=None, retry_in=None)
            await cls.catch_up()
            origin = Origin("up", entry, "master")
            if isinstance(answer.get("tick"), dict): await LiveService.accept(answer["tick"], 1, origin)
            cls.status = dict(cls.status, state="live")
            await JournalService.append("peering:live-connected", { "entry": entry, "url": target })
            synced = time.monotonic()
            while not cls._switch.is_set() and not cls.suspended:
                frame = await socket.frame(0.2)
                if frame is not None: await cls.receive(frame[1], origin)
                await cls.flush(socket)
                if time.monotonic() - synced >= settings.sync_interval:
                    synced = time.monotonic()
                    await cls.catch_up()
                if frame is None and not cls._outbox:
                    cls._wake.clear()
                    try: await asyncio.wait_for(cls._wake.wait(), 0.3)
                    except asyncio.TimeoutError: pass
            await socket.close()

    @staticmethod
    async def catch_up():
        from ..utils.link import UpstreamLink
        await UpstreamLink.sync()
        if settings.is_peer: await UpstreamLink.submit()
        if settings.is_master: LiveService.schedule_witness()

    @classmethod
    async def receive(cls, data, origin: Origin):
        if not isinstance(data, dict): return
        for obj in (data.get("objects") or [])[:live.MAX_FRAME_OBJECTS]:
            await LiveService.store(obj, origin)
        for item in (data.get("messages") or [])[:live.MAX_FRAME_MESSAGES]:
            if isinstance(item, dict) and set(item) == { "hops", "message" }:
                await LiveService.accept(item["message"], item["hops"], origin)

    @classmethod
    async def flush(cls, socket: LiveSocket):
        while cls._outbox:
            messages, objects = [], []
            while cls._outbox and len(messages) < live.MAX_FRAME_MESSAGES and len(objects) < live.MAX_FRAME_OBJECTS:
                kind, item = cls._outbox.popleft()
                (messages if kind == "message" else objects).append(item)
            payload = { "session": cls.session, "messages": messages, "objects": objects }
            try: answer = await socket.query("peering:live:send", payload)
            except LiveError:
                for item in reversed(objects): cls._outbox.appendleft(("object", item))
                for item in reversed(messages): cls._outbox.appendleft(("message", item))
                raise
            if not isinstance(answer, dict) or answer.get("error"):
                raise LiveError(str((answer or {}).get("error") or "SEND_FAILED"))
            for status in answer.get("results") or []:
                if status not in ("accepted", "duplicate"): LiveService.count(f"upstream-refused:{status}")

    @classmethod
    async def redirect(cls, body: dict) -> str:
        from ..utils.store import ObjectStore
        if not settings.is_peer: return "NOT_REDIRECTABLE"
        if body["by"] != cls.entry: return "NOT_FROM_UPSTREAM"
        if time.monotonic() - cls._redirected < settings.redirect_cooldown: return "COOLDOWN"
        target = body["target"]
        members = await ObjectStore.membership()
        member = members.get(target["node"]) if members else None
        problem = None
        if member is None or member.role != "master" or member.revoked_at is not None: problem = "TARGET_NOT_A_MASTER"
        elif member.url != target["url"]: problem = "TARGET_URL_MISMATCH"
        else:
            try:
                statement, _ = await NetClient.node(target["url"], NET_API)
                if statement["by"] != target["node"] or statement["role"] != "master" \
                        or statement["net"] != await BindingService.network():
                    problem = "TARGET_NOT_VERIFIED"
            except NetError as exc: problem = f"TARGET_{exc.code}"
        record = { "from": cls.entry, "target": target, "reason": body["reason"], "problem": problem }
        await JournalService.append("peering:redirect-refused" if problem else "peering:redirected", record)
        if problem:
            cls.status = dict(cls.status, last_redirect=dict(record, at=Clock.ts()))
            return problem
        cls._redirected = time.monotonic()
        cls.override = { "node": target["node"], "url": target["url"], "reason": body["reason"], "since": Clock.ts() }
        cls.status = dict(cls.status, last_redirect=dict(record, at=Clock.ts()))
        if cls._switch is not None: cls._switch.set()
        return "switching"

    @classmethod
    async def fallback(cls, reason: str):
        if cls.override is None: return
        await JournalService.append("peering:redirect-reverted", { "target": cls.override, "reason": reason })
        cls.override, cls._failures = None, 0
