from wf_peering.protocol import network
from wf_peering.services import BindingService
from wf_peering.settings import settings
from sqlalchemy import select
from urllib.parse import urlsplit
import re

from ..models import NetObject

PINNED = re.compile(r"/(?:[0-9a-f]{40}|[0-9a-f]{64})/.")
NONE = { "origin": "none", "seq": None, "policy": None, "signer": None, "signed_at": None, "references": None }


def pinned(url: str) -> bool:
    try: return bool(PINNED.search(urlsplit(url).path))
    except ValueError: return False


class ReferenceService:
    refused: str | None = None

    @staticmethod
    def configured() -> dict:
        return dict(settings.references or {})

    @classmethod
    def wanted(cls) -> tuple[dict | None, str | None]:
        configured = cls.configured()
        problem = network.references_problem(configured)
        if problem: return None, problem
        if not settings.debug and not all(pinned(url) for url in configured.values()):
            return None, "REFERENCE_NOT_PINNED"
        return configured, None

    @staticmethod
    async def current() -> dict:
        from .store import ObjectStore
        genesis = await BindingService.genesis()
        if genesis is None: return dict(NONE)
        policy, _, _ = await ObjectStore.policy()
        if policy["references"] is None: return dict(NONE)
        return { "origin": "primary", "seq": policy["seq"], "policy": policy["id"],
                 "signer": genesis["body"]["primary"]["node"], "signed_at": policy["ts"],
                 "references": dict(policy["references"]) }

    @staticmethod
    async def received(oid: str) -> dict | None:
        from webfluid.core.ext import db
        async with db.ensured_async_executor(model=NetObject) as e:
            row = (await e.exec(select(NetObject).where(NetObject.oid == oid))).first()
        if row is None: return None
        kind, _, node = row.source.partition(":")
        return { "source": "sync" if kind == "master" else kind, "node": node or None, "at": row.received_at }

    @classmethod
    async def status(cls, primary: bool) -> dict:
        current = await cls.current()
        configured = cls.configured()
        if primary: effect = "refused" if cls.refused else "source"
        else: effect = "ignored" if configured else "none"
        local = { "configured": len(configured), "effect": effect, "reason": cls.refused if primary else None }
        via = await cls.received(current["policy"]) if current["policy"] else None
        return dict(current, count=len(current["references"] or {}), via=via, local=local)
