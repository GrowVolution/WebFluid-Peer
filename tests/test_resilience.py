from datetime import timedelta

from test_master import STATE, net, signed, signer


async def admit(label: str, role: str = "master"):
    from wf_peering.protocol import network
    from wf_peering.services import IdentityService
    from fluid.utils.store import ObjectStore
    member = signer(label)
    admission = network.sign(IdentityService.signer, network.MEMBER_CONTEXT, {
        "net": await net(), "member": { "node": member.fingerprint, "key": member.public_key, "role": role,
                                        "url": f"https://{label}.example" if role == "master" else None, "app": None },
        "join": "4" * 64, "admitted_at": network.now_ts()
    })
    assert (await ObjectStore.put(admission, "test"))[1] in ("stored", "duplicate")
    return member


def statement(member, tick: dict, policy: str, roster: list, ts: str, **stats) -> dict:
    from wf_peering.protocol import fallback, network
    return network.sign(member, network.STATS_CONTEXT, {
        "net": tick["body"]["net"], "round": { "anchor": network.object_id(tick), "n": 1 }, "last": tick,
        "policy": policy, "roster": { "size": len(roster), "digest": fallback.roster_digest(roster) },
        "stats": dict({ "peers": 0, "apps": 0, "cpu": 10, "ram": 10, "uptime": 86400, "available": True }, **stats),
        "excluded": [], "detected_at": ts, "ts": ts
    })


async def test_the_primary_announces_its_fallback_configuration(client):
    from wf_peering.protocol import network
    from wf_peering.role import current
    from fluid.utils.network import NetworkService
    from fluid.utils.store import ObjectStore
    await NetworkService.maintain_policy(current().policy)
    policy, _, _ = await ObjectStore.policy()
    assert policy["fallback"] == { "after": 150, "collect": 60, "seal": 600 }
    assert await NetworkService.maintain_policy(current().policy) is None
    stored = await ObjectStore.objects(network.POLICY_CONTEXT)
    assert any(item["t"] == network.POLICY_V3_CONTEXT and item["body"]["fallback"] == policy["fallback"]
               for item in stored)
    live = (await client.get("/api/v1/status")).json()["live"]
    assert live["fallback"] == { "enabled": False }


async def test_fallback_records_are_authorized_stored_sealed_and_judged(client):
    from wf_peering.protocol import evidence, fallback, live, network
    from wf_peering.services import IdentityService
    from fluid.utils.chain import ChainService
    from fluid.utils.clock import Clock
    from fluid.utils.store import ObjectStore
    first, second = await admit("fallback-a"), await admit("fallback-b")
    peer = await admit("fallback-peer", "peer")
    stranger = signer("fallback-stranger")
    policy, _, _ = await ObjectStore.policy()
    before = Clock.now() - timedelta(minutes=10)
    tick = live.sign(IdentityService.signer, live.TICK_CONTEXT, {
        "net": await net(), "to": live.EVERYONE, "seq": 7, "boot": "boot-resilience-1", "interval": 30,
        "ts": network.now_ts(before)
    })
    roster = sorted([first.fingerprint, second.fingerprint])
    lost = network.now_ts(before + timedelta(minutes=3))
    statements = [statement(first, tick, policy["id"], roster, lost),
                  statement(second, tick, policy["id"], roster, lost, cpu=80)]
    phantom = statement(stranger, tick, policy["id"], roster, lost)
    own = statement(IdentityService.signer, tick, policy["id"], roster, lost)
    response = await signed(client, first, "/api/v1/net/fallback", { "objects": statements + [phantom, own] })
    assert response.status_code == 200, response.text
    assert [item["status"] for item in response.json()["results"]] == ["stored", "stored", "ROLE_NOT_ALLOWED",
                                                                       "ROLE_NOT_ALLOWED"]
    refused = await signed(client, first, "/api/v1/net/fallback", { "objects": [tick] })
    assert refused.status_code == 400 and refused.json()["detail"] == "INVALID_BODY"
    assert (await signed(client, first, "/api/v1/net/fallback", { "objects": [] })).status_code == 400
    assert (await signed(client, peer, "/api/v1/net/fallback", { "objects": statements })).status_code == 403

    winner, score = fallback.elect([item["body"] for item in statements])
    assert winner == first.fingerprint
    claim = network.sign(first, network.FALLBACK_CONTEXT, {
        "net": await net(), "round": { "anchor": network.object_id(tick), "n": 1 }, "policy": policy["id"],
        "statements": sorted(network.object_id(item) for item in statements), "excluded": [], "score": score,
        "interval": 30, "ts": network.now_ts(before + timedelta(minutes=4))
    })
    assert (await signed(client, first, "/api/v1/net/fallback", { "objects": [claim] })).json()["results"][0][
        "status"] == "stored"

    identifier = STATE["app_id"]
    bundle = (await client.get(f"/api/v1/apps/{identifier}/evidence")).json()
    assert { network.object_id(item) for item in bundle["fallback"] } == \
        { network.object_id(item) for item in statements + [claim] }
    result = evidence.evaluate(bundle, STATE["net"])["resilience"]
    assert result["status"] == "fallback" and result["fallback"]["node"] == first.fingerprint
    assert result["secondaries_at_outage"]["participants"] == 2 and result["sealed"] is False

    block = await ChainService.close_block()
    assert block["t"] == network.BLOCK_V2_CONTEXT and block["body"]["events"] == []
    assert set(block["body"]["records"]) == { network.object_id(item) for item in statements + [claim] }
    assert await ChainService.close_block() is None

    back = live.sign(IdentityService.signer, live.TICK_CONTEXT, {
        "net": await net(), "to": live.EVERYONE, "seq": 1, "boot": "boot-resilience-2", "interval": 30,
        "ts": network.now_ts(before + timedelta(minutes=8))
    })
    returned = network.sign(second, network.INCIDENT_CONTEXT, {
        "net": await net(), "kind": "returned", "round": { "anchor": network.object_id(tick), "n": 1 },
        "subject": IdentityService.node_id(), "claim": network.object_id(claim), "reason": "PRIMARY_TICK",
        "evidence": back, "detected_at": back["body"]["ts"], "ts": back["body"]["ts"]
    })
    await signed(client, second, "/api/v1/net/fallback", { "objects": [returned] })
    sealed = await ChainService.close_block()
    assert sealed["body"]["records"] == [network.object_id(returned)]
    bundle = (await client.get(f"/api/v1/apps/{identifier}/evidence")).json()
    result = evidence.evaluate(bundle, STATE["net"])["resilience"]
    assert result["status"] == "recovered" and result["sealed"] is True
    assert result["primary"]["returned_at"] == back["body"]["ts"] and result["fallback"]["end"] == "primary-returned"

    text = (await client.get("/")).text
    assert 'id="resilience"' in text and 'data-status="recovered"' in text


async def test_a_secondary_without_live_ticks_asks_the_primary_and_counts_the_tick_only_for_detection(client,
                                                                                                      monkeypatch):
    from wf_peering.protocol import live, network
    from wf_peering.protocol.election import Coordinator
    from wf_peering.services import BindingService, IdentityService
    from wf_peering.utils.netclient import NetClient
    from fluid.services import FallbackService, HeartbeatService, LiveService, LivenessService
    from fluid.utils.clock import Clock
    own = signer("probe-secondary")
    coordinator = Coordinator(own, (await BindingService.genesis())["body"])

    def tick(seq: int, moment, by=None) -> dict:
        return live.sign(by or IdentityService.signer, live.TICK_CONTEXT, {
            "net": coordinator.net, "to": live.EVERYONE, "seq": seq, "boot": "boot-probe-1", "interval": 30,
            "ts": network.now_ts(moment)
        })

    old = tick(1, Clock.now() - timedelta(minutes=10))
    coordinator.config.update(policy={ "id": network.ZERO, "values": {} }, roster=[own.fingerprint], last=old,
                              fallback={ "after": 150, "collect": 60, "seal": 600 })
    assert FallbackService.primary_lost(coordinator)
    coordinator.config["last"] = tick(2, Clock.now() - timedelta(seconds=60))
    assert not FallbackService.primary_lost(coordinator)
    coordinator.config.update(last=old, roster=[])
    assert not FallbackService.primary_lost(coordinator)
    coordinator.config.update(roster=[own.fingerprint], fallback=None)
    assert not FallbackService.primary_lost(coordinator)
    coordinator.config["fallback"] = { "after": 150, "collect": 60, "seal": 600 }

    answers, asked = [], []

    async def get(url, path, max_bytes=None):
        asked.append(path)
        return { "tick": answers.pop(0) }

    monkeypatch.setattr(NetClient, "get", staticmethod(get))
    fresh = tick(3, Clock.now())
    answers += [dict(fresh, sig="A" * 86), tick(4, Clock.now(), signer("probe-stranger")), fresh]
    heard, network_time = HeartbeatService.last, LivenessService.tick_body
    FallbackService.coordinator = coordinator
    try:
        for _ in range(3): await FallbackService.probe_primary(coordinator)
    finally:
        FallbackService.coordinator = None
    assert asked == ["/api/v1/net/clock"] * 3 and coordinator.config["last"] == fresh
    assert not FallbackService.primary_lost(coordinator) and coordinator.outage is None
    assert live.message_id(fresh) not in LiveService.seen
    assert HeartbeatService.last is heard and LivenessService.tick_body is network_time
