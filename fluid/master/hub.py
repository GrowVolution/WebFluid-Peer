from webfluid.utils.logging import factory as log_factory
from wf_peering.protocol import live
from wf_peering.services import BindingService, IdentityService
from wf_peering.settings import settings
from dataclasses import dataclass
import asyncio, secrets, time

from ..exceptions import NetFailure
from ..utils.clock import Clock

HELLO = "peering:live:hello"
SEND = "peering:live:send"
CHANNEL = "peering:live:"
SESSION_TTL = 900


@dataclass
class Session:
    token: str
    node: str
    role: str
    key: str
    channel: str
    location: dict | None
    name: str | None
    since: str
    used: float


class EventHubService:
    enabled: bool = False
    sessions: dict[str, Session] = {}
    by_node: dict[str, str] = {}
    channels: dict[str, str] = {}
    seen: dict[str, dict] = {}
    _outgoing: dict[str, dict] = {}
    _flushing: bool = False

    @classmethod
    def setup(cls):
        from webfluid.core.ext import events
        events.query(HELLO, internal=False)(cls.hello_query)
        events.query(SEND, internal=False)(cls.send_query)
        cls.enabled = True

    @classmethod
    def reset(cls):
        cls.sessions, cls.by_node, cls.seen, cls._outgoing = {}, {}, {}, {}

    @classmethod
    def connected(cls, node: str | None) -> bool:
        return node is not None and node in cls.by_node and node in cls.channels

    @classmethod
    def participants(cls) -> list[Session]:
        return [cls.sessions[token] for token in cls.by_node.values() if token in cls.sessions]

    @classmethod
    def prune(cls):
        limit = time.monotonic() - SESSION_TTL
        for token, session in list(cls.sessions.items()):
            if session.used < limit:
                cls.sessions.pop(token, None)
                if cls.by_node.get(session.node) == token: cls.by_node.pop(session.node, None)

    @classmethod
    async def hello_query(cls, data):
        if not isinstance(data, dict) or set(data) != { "hello" }: return { "error": "INVALID_BODY" }
        try: return await cls.hello(data["hello"])
        except NetFailure as exc: return { "error": exc.code }

    @classmethod
    async def hello(cls, msg) -> dict:
        from webfluid.core.ext import events
        from ..services.live import LiveService
        from ..services.liveness import LivenessService
        from ..utils.network import NetworkService
        net = await BindingService.network()
        if net is None: raise NetFailure("NOT_READY")
        body, problem = live.check(msg, net, Clock.now(), (live.HELLO_CONTEXT,))
        if problem: raise NetFailure(LiveService.refuse(problem))
        own = IdentityService.node_id()
        if body["to"] != own: raise NetFailure(LiveService.refuse("WRONG_TARGET"))
        role = await NetworkService.role_of(body["by"], msg["key"])
        if role is None: raise NetFailure(LiveService.refuse("NOT_A_MEMBER"))
        if role != body["role"]: raise NetFailure(LiveService.refuse("ROLE_MISMATCH"))
        binding = await BindingService.get()
        from ..services.public_events import PublicEventService
        if role == "master" and body["by"] == ((binding or {}).get("entry") or {}).get("node") \
                and not PublicEventService.suspended:
            raise NetFailure(LiveService.refuse("RELAY_LOOP"))
        if await NetworkService.used(body["by"], body["nonce"]): raise NetFailure(LiveService.refuse("REPLAYED"))
        cls.prune()
        channel = cls.channels.get(body["by"])
        if channel is None:
            channel = CHANNEL + secrets.token_urlsafe(24)
            events.create_signal(channel, internal=False)
            cls.channels[body["by"]] = channel
        previous = cls.by_node.get(body["by"])
        if previous: cls.sessions.pop(previous, None)
        token = secrets.token_urlsafe(32)
        cls.sessions[token] = Session(token, body["by"], role, msg["key"], channel, body.get("location"),
                                      body.get("name"), Clock.ts(), time.monotonic())
        cls.by_node[body["by"]] = token
        LiveService.count("hello")
        return { "session": token, "channel": channel, "node": own, "net": net, "interval": settings.net_interval,
                 "tick": LivenessService.tick if settings.is_master else None }

    @classmethod
    async def send_query(cls, data):
        try: return await cls.send(data)
        except NetFailure as exc: return { "error": exc.code }

    @classmethod
    async def send(cls, data) -> dict:
        from ..services.live import LiveService, Origin
        if not isinstance(data, dict) or not set(data) <= { "session", "messages", "objects" }:
            raise NetFailure("INVALID_BODY")
        session = cls.sessions.get(data.get("session")) if isinstance(data.get("session"), str) else None
        if session is None or cls.by_node.get(session.node) != session.token: raise NetFailure("UNKNOWN_SESSION")
        messages, objects = data.get("messages") or [], data.get("objects") or []
        if not isinstance(messages, list) or not isinstance(objects, list) or len(messages) > live.MAX_FRAME_MESSAGES \
                or len(objects) > live.MAX_FRAME_OBJECTS:
            raise NetFailure("INVALID_BODY")
        session.used = time.monotonic()
        origin = Origin("down", session.node, session.role)
        results, stored = [], []
        for item in messages:
            if not isinstance(item, dict) or set(item) != { "hops", "message" }:
                results.append("INVALID_ITEM")
                continue
            status, body = await LiveService.accept(item["message"], item["hops"], origin)
            results.append(status)
            if status == "accepted" and session.role == "app" and body["by"] == session.node \
                    and item["message"]["t"] == live.ACK_CONTEXT:
                await cls.app_ack(session, item["message"], body)
        for obj in objects:
            oid, status = await LiveService.store(obj, origin)
            stored.append({ "id": oid, "status": status })
        answer = { "results": results, "objects": stored }
        if session.node in cls.seen: answer["seen"] = cls.seen.pop(session.node)
        return answer

    @classmethod
    async def app_ack(cls, session: Session, msg: dict, body: dict):
        from ..utils.apps import AppRegistry
        head = body["state"].get("head")
        if head is None: return
        try:
            answer = await AppRegistry.heartbeat({}, msg["key"], { "head": head, "name": session.name },
                                                 live.message_id(msg))
            cls.seen[session.node] = { "seen": answer["seen"], "policy": answer["policy"] }
        except NetFailure as exc:
            cls.seen[session.node] = { "error": exc.code }

    @classmethod
    def _queue(cls, node: str, kind: str, item):
        if not cls.connected(node): return
        frame = cls._outgoing.setdefault(node, { "messages": [], "objects": [] })
        frame[kind].append(item)
        if not cls._flushing:
            cls._flushing = True
            asyncio.get_running_loop().call_soon(cls._flush)

    @classmethod
    def _flush(cls):
        from webfluid.core.ext import events
        cls._flushing = False
        outgoing, cls._outgoing = cls._outgoing, {}
        for node, frame in outgoing.items():
            channel = cls.channels.get(node)
            if channel is None: continue
            messages, objects = frame["messages"], frame["objects"]
            while messages or objects:
                part = { "messages": messages[:live.MAX_FRAME_MESSAGES], "objects": objects[:live.MAX_FRAME_OBJECTS] }
                messages, objects = messages[live.MAX_FRAME_MESSAGES:], objects[live.MAX_FRAME_OBJECTS:]
                try: events.trigger(channel, part)
                except Exception as exc: log_factory.exception(exc, "[peering] Publishing a live frame failed.")

    @classmethod
    def publish(cls, node: str, msg: dict, hops: int):
        cls._queue(node, "messages", { "hops": hops, "message": msg })

    @classmethod
    def broadcast(cls, msg: dict, hops: int, roles: tuple | None = None, exclude: str | None = None):
        for session in cls.participants():
            if session.node == exclude or (roles is not None and session.role not in roles): continue
            cls.publish(session.node, msg, hops)

    @classmethod
    def push(cls, obj: dict, exclude: str | None = None):
        for session in cls.participants():
            if session.role in ("master", "peer") and session.node != exclude: cls._queue(session.node, "objects", obj)

    @classmethod
    def snapshot(cls) -> dict:
        roles = {}
        for session in cls.participants(): roles[session.role] = roles.get(session.role, 0) + 1
        return { "enabled": cls.enabled, "sessions": roles }
