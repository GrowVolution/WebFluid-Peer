from webfluid.utils.logging import factory as log_factory
from wf_peering.exceptions import CanonicalError
from wf_peering.protocol import network, operators as ops
from wf_peering.settings import NET_API
from wf_peering.utils.netclient import NetClient, NetError
import asyncio, time

from ..utils import legal
from ..utils.clock import Clock
from ..utils.store import ObjectStore

FETCH_TIMEOUT = 4
FETCH_LIMIT = 64 * 1024
REFRESH = 6 * 3600
RETRY = 300

CHANNELS = ("email", "phone", "contact_form")
USABLE = (None, "OPERATOR_UNREGISTERED")


def _channel(key: str, value) -> str | None:
    if not isinstance(value, str) or not value.strip(): return None
    value = value.strip()
    if key == "contact_form" and not value.startswith(("https://", "http://")): return None
    return value


def channels(imprint) -> dict:
    if not isinstance(imprint, dict): return {}
    found = { key: _channel(key, imprint.get(key)) for key in CHANNELS }
    return { key: value for key, value in found.items() if value }


class ContactService:
    verified: dict | None = None
    attempted: float | None = None
    _lock: asyncio.Lock | None = None

    @staticmethod
    async def declaration() -> tuple[dict | None, str | None]:
        members = await ObjectStore.membership()
        if members is None or not members.primary: return None, "NOT_READY"
        latest, unresolved, _ = ops.declarations(await ObjectStore.objects(network.OPERATOR_CONTEXT), members,
                                                 members.net, Clock.now(), network.OPERATOR_MAX_AGE,
                                                 network.CLOCK_SKEW)
        entry, reason = latest.get(members.primary), unresolved.get(members.primary)
        if entry is None or reason not in USABLE: return None, reason or "OPERATOR_MISSING"
        return entry["body"], None

    @classmethod
    def held(cls, body: dict) -> dict | None:
        found = cls.verified
        if found is None or found["node"] != body["by"] or found["digest"] != body["imprint"]: return None
        return found

    @classmethod
    def reset(cls):
        cls.verified, cls.attempted = None, None

    @classmethod
    async def _fetch(cls, body: dict) -> dict | None:
        cls.attempted = time.monotonic()
        try:
            document = await asyncio.wait_for(NetClient.get(body["url"], f"{NET_API}/operator", FETCH_LIMIT),
                                              FETCH_TIMEOUT)
        except (NetError, asyncio.TimeoutError):
            return cls.held(body)
        imprint = document.get("imprint") if isinstance(document, dict) else None
        try: digest = legal.imprint_digest(imprint) if isinstance(imprint, dict) else None
        except (CanonicalError, TypeError, ValueError): digest = None
        if digest != body["imprint"]:
            log_factory.warning(f"[peering] The imprint served by {body['url']} does not match the signed operator "
                                f"declaration #{body['seq']} of the primary master.")
            return cls.held(body)
        cls.verified = { "node": body["by"], "digest": body["imprint"], "seq": body["seq"],
                         "contact": channels(imprint), "verified_at": Clock.ts() }
        return cls.verified

    @classmethod
    async def refresh(cls, force: bool = False) -> dict | None:
        body, _ = await cls.declaration()
        if body is None: return None
        held = cls.held(body)
        if not force:
            if held and (Clock.now() - network.parse_ts(held["verified_at"])).total_seconds() < REFRESH: return held
            if cls.attempted is not None and time.monotonic() - cls.attempted < RETRY: return held
        if cls._lock is None: cls._lock = asyncio.Lock()
        async with cls._lock:
            return await cls._fetch(body)

    @classmethod
    async def hint(cls, config, primary: bool) -> dict:
        if primary:
            return { "source": "own", "operator": None, "contact": channels(legal.public_imprint(config)),
                     "verified_at": None, "imprint": None, "reason": None }
        body, reason = await cls.declaration()
        if body is None:
            return { "source": "primary", "operator": None, "contact": {}, "verified_at": None, "imprint": None,
                     "reason": reason }
        found = await cls.refresh()
        return { "source": "primary", "operator": body["operator"]["name"],
                 "contact": found["contact"] if found else {}, "verified_at": found["verified_at"] if found else None,
                 "imprint": None if found else body["url"].rstrip("/") + "/imprint",
                 "reason": None if found else "CONTACT_UNVERIFIED" }
