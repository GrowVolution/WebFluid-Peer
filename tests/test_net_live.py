from datetime import timedelta
import asyncio, json, os, pytest

from test_master import join, net, master_id, signed, signer

STATE = {}


def hello(member, role: str, to: str, net_value: str, **changes) -> dict:
    from wf_peering.protocol import live, network
    body = dict({ "net": net_value, "to": to, "role": role, "nonce": os.urandom(12).hex(), "boot": "boot-tests-1",
                  "location": { "lat": 501, "lon": 87, "country": "DE" }, "ts": network.now_ts() }, **changes)
    return live.sign(member, live.HELLO_CONTEXT, body)


def ack(member, tick: dict, role: str = "peer", upstream: str | None = None, state: dict | None = None,
        to: str | None = None) -> dict:
    from wf_peering.protocol import live, network
    from wf_peering.services import IdentityService
    from fluid.utils.clock import Clock
    return live.sign(member, live.ACK_CONTEXT, {
        "net": tick["body"]["net"], "to": to or tick["body"]["by"], "tick": network.object_id(tick),
        "seq": tick["body"]["seq"], "role": role, "upstream": upstream or IdentityService.node_id(),
        "state": state if state is not None else { "cursor": 1, "height": 0 }, "ts": Clock.ts()
    })


async def until(check, timeout: float = 10):
    async with asyncio.timeout(timeout):
        while not check(): await asyncio.sleep(0.01)


async def journal_kinds() -> list[str]:
    from webfluid.core.ext import db
    from sqlalchemy import select
    from wf_peering.models.ledger import JournalEntry
    async with db.async_executor(model=JournalEntry) as e:
        return list((await e.exec(select(JournalEntry.kind))).all())


@pytest.fixture
def clock():
    from fluid.utils.clock import Clock
    yield Clock
    Clock.offset = None


@pytest.fixture(scope="module")
async def members(client):
    peer, master, app = signer("live-peer"), signer("live-master"), signer("live-app")
    response, _ = await join(client, peer, "peer")
    assert response.status_code == 200, response.text
    from fluid.utils.store import ObjectStore
    from wf_peering.protocol import network
    from wf_peering.services import IdentityService
    admission = network.sign(IdentityService.signer, network.MEMBER_CONTEXT, {
        "net": await net(), "member": { "node": master.fingerprint, "key": master.public_key, "role": "master",
                                        "url": "https://live-master.example", "app": None },
        "join": "2" * 64, "admitted_at": network.now_ts()
    })
    assert (await ObjectStore.put(admission, "test"))[1] == "stored"
    app_admission = network.sign(IdentityService.signer, network.MEMBER_CONTEXT, {
        "net": await net(), "member": { "node": app.fingerprint, "key": app.public_key, "role": "app",
                                        "url": "https://live-app.example", "app": network.app_id(app.public_key) },
        "join": "3" * 64, "admitted_at": network.now_ts()
    })
    assert (await ObjectStore.put(app_admission, "test"))[1] == "stored"
    return { "peer": peer, "master": master, "app": app }


async def test_the_public_socket_exposes_only_the_two_peering_queries(fluid):
    from webfluid.core.ext import events
    from fluid.master.hub import HELLO, SEND
    queries = events._queries._queries
    public = { name for name, data in queries.items() if not data["internal"] }
    assert public == { HELLO, SEND }
    channels = { name for name in events._events._events if not events._events.is_internal(name) }
    assert all(name.startswith("peering:live:") for name in channels)


async def test_hello_checks_signature_network_membership_role_target_freshness_and_replay(fluid, members):
    from fluid.master.hub import EventHubService
    own, net_value = await master_id(), await net()
    peer = members["peer"]
    good = hello(peer, "peer", own, net_value)
    answer = await EventHubService.hello_query({ "hello": good })
    assert answer["node"] == own and answer["channel"].startswith("peering:live:") and answer["session"]
    assert await EventHubService.hello_query({ "hello": good }) == { "error": "REPLAYED" }
    forged = dict(hello(peer, "peer", own, net_value), sig="A" * 86)
    assert (await EventHubService.hello_query({ "hello": forged }))["error"] == "INVALID_SIGNATURE"
    cases = {
        "NETWORK_MISMATCH": hello(peer, "peer", own, "n1.AAAAAAAAAAAAAAAAAAAAAA"),
        "WRONG_TARGET": hello(peer, "peer", "B" * 22, net_value),
        "NOT_A_MEMBER": hello(signer("live-stranger"), "peer", own, net_value),
        "ROLE_MISMATCH": hello(peer, "master", own, net_value),
        "STALE_MESSAGE": hello(peer, "peer", own, net_value, ts="2020-01-01T00:00:00Z"),
        "INVALID_LOCATION": hello(peer, "peer", own, net_value, location={ "lat": 999, "lon": 0, "country": None })
    }
    for code, message in cases.items():
        assert await EventHubService.hello_query({ "hello": message }) == { "error": code }, code
    assert await EventHubService.hello_query({ "hello": good, "extra": 1 }) == { "error": "INVALID_BODY" }
    again = await EventHubService.hello_query({ "hello": hello(peer, "peer", own, net_value) })
    assert again["channel"] == answer["channel"] and again["session"] != answer["session"]
    assert await EventHubService.send_query({ "session": answer["session"], "messages": [] }) \
        == { "error": "UNKNOWN_SESSION" }
    STATE["peer_session"] = again["session"]


async def test_only_masters_may_relay_and_every_message_is_verified(fluid, members, clock):
    from fluid.master.hub import EventHubService
    from fluid.services import HeartbeatService, LivenessService
    from wf_peering.protocol import live
    tick = await HeartbeatService.beat()
    session = STATE["peer_session"]
    relayed = ack(members["master"], tick, "master", state={ "available": True, "cpu": 5, "ram": 5, "location": None,
                                                              "counts": { "app": 0, "master": 0, "peer": 0 },
                                                              "height": 0, "objects": 1 }, to="masters")
    answer = await EventHubService.send_query({ "session": session, "messages": [{ "hops": 0, "message": relayed }] })
    assert answer["results"] == ["RELAY_NOT_ALLOWED"]
    tampered = ack(members["peer"], tick)
    tampered = dict(tampered, body=dict(tampered["body"], seq=tampered["body"]["seq"] + 1))
    own = ack(members["peer"], tick)
    answer = await EventHubService.send_query({ "session": session, "messages": [
        { "hops": 0, "message": tampered }, { "hops": 0, "message": own }, { "hops": 0, "message": own },
        { "hops": 99, "message": own }, { "message": own }] })
    assert answer["results"] == ["INVALID_SIGNATURE", "accepted", "duplicate", "TOO_MANY_HOPS", "INVALID_ITEM"]
    assert LivenessService.alive(members["peer"].fingerprint)
    assert LivenessService.entries[members["peer"].fingerprint].upstream == await master_id()
    master_session = (await EventHubService.hello_query({ "hello": hello(members["master"], "master",
                                                                          await master_id(), await net()) }))["session"]
    answer = await EventHubService.send_query({ "session": master_session, "messages": [{ "hops": 1,
                                                                                         "message": relayed }] })
    assert answer["results"] == ["accepted"]
    body = dict({ key: value for key, value in tick["body"].items() if key != "by" }, seq=tick["body"]["seq"] + 50)
    forged_tick = live.sign(members["master"], live.TICK_CONTEXT, body)
    answer = await EventHubService.send_query({ "session": master_session, "messages": [{ "hops": 1,
                                                                                         "message": forged_tick }] })
    assert answer["results"] == ["ROLE_NOT_ALLOWED"]
    STATE["master_session"] = master_session


async def test_http_entry_point_uses_the_same_verification(client, members):
    from fluid.services import HeartbeatService
    tick = await HeartbeatService.beat()
    message = ack(members["peer"], tick)
    answer = await signed(client, members["peer"], "/api/v1/net/live", { "messages": [{ "hops": 0,
                                                                                      "message": message }] })
    assert answer.json() == { "results": ["accepted"] }
    state = { "available": True, "cpu": 1, "ram": 1, "location": None, "height": 0, "objects": 0,
              "counts": { "app": 0, "master": 0, "peer": 0 } }
    relayed = ack(members["master"], tick, "master", to="masters", state=state)
    foreign = await signed(client, members["peer"], "/api/v1/net/live", { "messages": [{ "hops": 0,
                                                                                       "message": relayed }] })
    assert foreign.json() == { "results": ["RELAY_NOT_ALLOWED"] }
    anonymous = await client.post("/api/v1/net/live", content=json.dumps({ "messages": [] }))
    assert anonymous.json()["detail"] == "UNAUTHENTICATED"


async def test_inactivity_expires_after_the_configured_hours_and_a_return_is_accepted(fluid, members, clock,
                                                                                     monkeypatch):
    from fluid.services import HeartbeatService, LiveService, LivenessService, Origin
    from wf_peering.settings import settings
    monkeypatch.setattr(settings, "net_interval", 600)
    monkeypatch.setattr(settings, "inactive_hours", 1.0)
    peer = members["peer"].fingerprint
    origin = Origin("down", peer, "peer")
    tick = await HeartbeatService.beat()
    assert (await LiveService.accept(ack(members["peer"], tick), 0, origin))[0] == "accepted"
    assert LivenessService.status(peer) == "alive"
    for minute in (10, 20, 29):
        clock.offset = timedelta(minutes=minute)
        await HeartbeatService.beat()
    assert LivenessService.status(peer) == "alive"
    clock.offset = timedelta(minutes=40)
    await HeartbeatService.beat()
    assert LivenessService.status(peer) == "down" and peer in LivenessService.active("peer")
    for minute in (50, 59):
        clock.offset = timedelta(minutes=minute)
        await HeartbeatService.beat()
    assert not LivenessService.entries[peer].removed
    clock.offset = timedelta(minutes=70)
    await HeartbeatService.beat()
    assert LivenessService.entries[peer].removed and peer not in LivenessService.active("peer")
    assert LivenessService.status(peer) == "removed"
    from fluid.services import BlockWorkService
    assert peer not in [BlockWorkService.pick(set())]
    tick = await HeartbeatService.beat()
    returned = LivenessService.returned
    assert (await LiveService.accept(ack(members["peer"], tick), 0, origin))[0] == "accepted"
    assert LivenessService.status(peer) == "alive" and LivenessService.returned == returned + 1
    kinds = await journal_kinds()
    assert "peering:members-inactive" in kinds and "peering:member-returned" in kinds


async def test_a_clock_gap_freezes_judgement_instead_of_expiring_everyone(fluid, members, clock, monkeypatch):
    from fluid.services import LivenessService
    from wf_peering.protocol import live, network
    from wf_peering.services import IdentityService
    from wf_peering.settings import settings
    monkeypatch.setattr(settings, "inactive_hours", 1.0)
    saved = (dict(LivenessService.entries), LivenessService.now, LivenessService.tick, LivenessService.tick_body,
             LivenessService.interval)
    try:
        LivenessService.entries, LivenessService.tick_body, LivenessService.now = {}, None, None
        primary = IdentityService.signer
        first = live.sign(primary, live.TICK_CONTEXT, { "net": await net(), "to": "*", "seq": 1, "boot": "boot-gap-01",
                                                        "interval": 30, "ts": network.now_ts() })
        await LivenessService.observe_tick(first, first["body"])
        await LivenessService.ack(ack(members["peer"], first)["body"])
        clock.offset = timedelta(hours=3)
        later = live.sign(primary, live.TICK_CONTEXT, dict({ key: value for key, value in first["body"].items()
                                                             if key != "by" }, seq=2, ts=network.now_ts(clock.now())))
        await LivenessService.observe_tick(later, later["body"])
        node = members["peer"].fingerprint
        assert not LivenessService.entries[node].removed and LivenessService.status(node) == "alive"
        for seq in range(3, 6):
            clock.offset = timedelta(hours=3, seconds=30 * (seq - 2))
            tick = live.sign(primary, live.TICK_CONTEXT, dict({ key: value for key, value in first["body"].items()
                                                                if key != "by" }, seq=seq,
                                                              ts=network.now_ts(clock.now())))
            await LivenessService.observe_tick(tick, tick["body"])
        assert LivenessService.status(node) == "down" and not LivenessService.entries[node].removed
    finally:
        (LivenessService.entries, LivenessService.now, LivenessService.tick, LivenessService.tick_body,
         LivenessService.interval) = saved


async def test_overload_is_announced_once_and_excludes_the_master(fluid, members):
    from fluid.services import CapacityService, LivenessService
    from wf_peering.services import IdentityService
    CapacityService.configure()
    before = len(CapacityService.announced)
    assert await CapacityService.observe(50, 50) is None
    message = await CapacityService.observe(95, 40)
    assert message["body"]["available"] is False and message["body"]["reason"] == "cpu"
    assert await CapacityService.observe(97, 99) is None and not CapacityService.available()
    assert len(CapacityService.announced) == before + 1
    for _ in range(2): assert await CapacityService.observe(70, 70) is None
    recovered = await CapacityService.observe(70, 70)
    assert recovered["body"]["reason"] == "recovered" and CapacityService.available()
    assert recovered["body"]["seq"] == message["body"]["seq"] + 1
    own = IdentityService.node_id()
    assert LivenessService.loads.get(own) is None or LivenessService.loads[own]["seq"] == recovered["body"]["seq"]


async def test_spreading_redirects_by_distance_and_respects_the_cooldown(fluid, members, monkeypatch):
    from fluid.master.hub import EventHubService
    from fluid.services import LivenessService, SpreadService
    from fluid.services.liveness import Entry
    from wf_peering.services import LocationService
    monkeypatch.setattr(LocationService, "location", { "lat": 525, "lon": 134, "country": "DE" })
    master = members["master"].fingerprint
    LivenessService.entries[master] = Entry(master, "master", last=LivenessService.now, upstream=await master_id(),
                                            state={ "available": True, "cpu": 1, "ram": 1,
                                                    "location": { "lat": 501, "lon": 87, "country": "DE" },
                                                    "counts": { "app": 0, "master": 0, "peer": 0 }, "height": 0,
                                                    "objects": 0 })
    peer = members["peer"].fingerprint
    LivenessService.entries[peer].last, LivenessService.entries[peer].upstream = LivenessService.now, await master_id()
    sent = []
    monkeypatch.setattr(EventHubService, "publish", classmethod(lambda cls, node, msg, hops: sent.append((node, msg))))
    SpreadService.reset()
    issued = await SpreadService.evaluate()
    assert [(item["node"], item["target"], item["reason"]) for item in issued] == [(peer, master, "distance")]
    assert sent and sent[0][0] == peer and sent[0][1]["body"]["target"]["url"] == "https://live-master.example"
    assert await SpreadService.evaluate() == []
    LivenessService.entries[master].state = dict(LivenessService.entries[master].state, available=False)
    SpreadService.reset()
    assert await SpreadService.evaluate() == []
    LivenessService.entries.pop(master, None)


async def test_block_work_is_delegated_verified_and_never_doubles_a_transaction(client, members, monkeypatch):
    from fluid.services import BlockWorkService, LiveService, LivenessService, Origin
    from fluid.utils.chain import ChainService
    from wf_peering.protocol import chain, live, network
    from wf_peering.services import IdentityService
    from wf_peering.settings import settings
    monkeypatch.setattr(settings, "work_timeout", 2)
    app = members["app"]
    app_id = network.app_id(app.public_key)
    events = []
    for index in range(3):
        event = network.sign(app, network.EVENT_CONTEXT, { "net": await net(), "app": app_id, "ns": "test",
                                                           "type": "test:mint", "commit": f"{index}" * 64,
                                                           "nonce": os.urandom(12).hex(), "ts": network.now_ts() })
        assert (await signed(client, app, "/api/v1/net/events", { "event": event })).json()["status"] == "submitted"
        events.append(network.object_id(event))
    peer = members["peer"]
    assert LivenessService.alive(peer.fingerprint)
    BlockWorkService.reset()
    origin = Origin("down", peer.fingerprint, "peer")
    task = asyncio.create_task(BlockWorkService.round())
    await until(lambda: BlockWorkService.jobs or task.done())
    job = next(iter(BlockWorkService.jobs.values()))
    assert job.worker == peer.fingerprint and sorted(job.ids) == sorted(events)

    def result(signer_, ids, ok=True, root=None):
        return live.sign(signer_, live.RESULT_CONTEXT, {
            "net": job.events[0]["body"]["net"], "to": IdentityService.node_id(),
            "job": job.job, "root": root or chain.block_root(ids),
            "verdicts": [{ "event": item, "ok": ok, "reason": None if ok else "APP_KEY_MISMATCH" } for item in ids],
            "ts": network.now_ts()
        })

    assert BlockWorkService.result(result(members["master"], job.ids), result(members["master"], job.ids)["body"]) \
        == "NOT_ASSIGNED"
    good = result(peer, job.ids)
    assert (await LiveService.accept(good, 1, origin))[0] == "accepted"
    assert (await LiveService.accept(good, 1, origin))[0] == "duplicate"
    block = await task
    assert block is not None and block["body"]["events"] == job.ids
    assert BlockWorkService.history[-1]["workers"] == [peer.fingerprint]
    late = result(peer, job.ids, ok=False)
    assert (await LiveService.accept(late, 1, origin))[0] == "accepted" and BlockWorkService.counters.get("late")
    assert await ChainService.close_block() is None
    state, _, conflicts = await ChainService.state()
    assert not conflicts and all(list(state.positions).count(item) == 1 for item in events)
    STATE["height"] = block["body"]["height"]


async def test_refusals_are_rechecked_and_silence_falls_back_to_the_masters(client, members, monkeypatch):
    from fluid.services import BlockWorkService, LiveService, LivenessService, Origin
    from wf_peering.protocol import chain, live, network
    from wf_peering.services import IdentityService
    from wf_peering.settings import settings
    monkeypatch.setattr(settings, "work_timeout", 0.5)
    app = members["app"]
    app_id = network.app_id(app.public_key)
    event = network.sign(app, network.EVENT_CONTEXT, { "net": await net(), "app": app_id, "ns": "test",
                                                       "type": "test:mint", "commit": "e" * 64,
                                                       "nonce": os.urandom(12).hex(), "ts": network.now_ts() })
    await signed(client, app, "/api/v1/net/events", { "event": event })
    identifier = network.object_id(event)
    peer = members["peer"]
    BlockWorkService.reset()
    task = asyncio.create_task(BlockWorkService.round())
    await until(lambda: BlockWorkService.jobs or task.done())
    job = next(iter(BlockWorkService.jobs.values()))
    lie = live.sign(peer, live.RESULT_CONTEXT, {
        "net": await net(), "to": IdentityService.node_id(), "job": job.job, "root": chain.block_root(job.ids),
        "verdicts": [{ "event": identifier, "ok": False, "reason": "APP_KEY_MISMATCH" }], "ts": network.now_ts()
    })
    assert (await LiveService.accept(lie, 1, Origin("down", peer.fingerprint, "peer")))[0] == "accepted"
    block = await task
    assert block["body"]["events"] == [identifier] and BlockWorkService.flagged[peer.fingerprint] == 1
    silent = network.sign(app, network.EVENT_CONTEXT, { "net": await net(), "app": app_id, "ns": "test",
                                                        "type": "test:mint", "commit": "f" * 64,
                                                        "nonce": os.urandom(12).hex(), "ts": network.now_ts() })
    await signed(client, app, "/api/v1/net/events", { "event": silent })
    for node in list(LivenessService.entries):
        if node != peer.fingerprint: LivenessService.entries.pop(node, None)
    block = await BlockWorkService.round()
    assert block["body"]["events"] == [network.object_id(silent)]
    assert BlockWorkService.counters["timeout"] >= 1
    assert BlockWorkService.history[-1]["workers"] == [IdentityService.node_id()]
    LivenessService.entries.pop(peer.fingerprint, None)
    assert BlockWorkService.pick(set()) == IdentityService.node_id()
    assert BlockWorkService.pick({ IdentityService.node_id() }) is None
