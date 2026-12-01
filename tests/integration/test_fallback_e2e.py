from wf_peering.protocol import evidence, live, network
from wf_peering.protocol.canonical import canonical
from wf_peering.protocol.signing import b64decode, b64encode, Signer
from datetime import datetime, timedelta, UTC
from pathlib import Path
import httpx2, json, os, pytest, secrets, shutil, subprocess, webfluid

from test_network_e2e import ADDITIVE, app_node, get, legal, peer_node, free_port, wait, workspace

pytestmark = pytest.mark.skipif(os.environ.get("PEERING_E2E") != "1", reason="set PEERING_E2E=1 to run the "
                                                                                  "multi-process fallback test")

SECONDARIES = ("a", "b", "c")
FALLBACK = { "PEERING_FALLBACK_AFTER": 30, "PEERING_FALLBACK_COLLECT": 10, "PEERING_FALLBACK_SEAL": 60 }
COMMON = { "PEERING_SYNC_INTERVAL": 6, "PEERING_RECONNECT_MAX": 4 }
LIVE_PATH = "/api/v1/net/live"

EVALUATE = '''import { readFileSync } from "node:fs"
import { pathToFileURL } from "node:url"
const { verifier } = await import(pathToFileURL(process.argv[2]).href)
const data = JSON.parse(readFileSync(process.argv[3], "utf-8"))
const result = await verifier.evaluate(data.bundle, { anchor: data.anchor, operators: data.operators,
    now: Date.parse(data.now) })
console.log(JSON.stringify(result.resilience))
'''


def fallback(url: str) -> dict:
    return ((get(f"{url}/api/v1/status") or {}).get("live") or {}).get("fallback") or {}


def outage(url: str) -> dict:
    return fallback(url).get("outage") or {}


def resilience(url: str) -> dict:
    return (get(f"{url}/api/v1/status") or {}).get("resilience") or {}


def parse(ts: str) -> datetime:
    return network.parse_ts(ts)


def objects(url: str) -> list:
    found, after = [], 0
    while True:
        page = get(f"{url}/api/v1/net/objects?after={after}&limit=200") or {}
        found += [item["object"] for item in page.get("objects") or []]
        if not page.get("more"): return found
        after = page["next"]


def aligned(secondaries: dict) -> bool:
    states = { name: fallback(url) for name, url in secondaries.items() }
    return all(state.get("settings") == { "after": 30, "collect": 10, "seal": 60 } and state.get("roster") == 3
               and state.get("last_tick") for state in states.values())


def elected(secondaries: dict) -> str | None:
    states = { name: outage(url) for name, url in secondaries.items() }
    leaders = [name for name, state in states.items() if state.get("state") == "fallback"]
    if len(leaders) != 1: return None
    node = states[leaders[0]].get("fallback")
    followers = [name for name, state in states.items()
                 if state.get("state") == "following" and state.get("fallback") == node]
    return leaders[0] if len(followers) == 2 and fallback(secondaries[leaders[0]]).get("ticking") else None


def inject(url: str, aud: str, net: str, signer: Signer, message: dict) -> list:
    raw = canonical({ "messages": [{ "hops": 0, "message": message }] })
    header = network.request_header(signer, net, aud, "POST", LIVE_PATH, raw, b64encode(secrets.token_bytes(18)))
    response = httpx2.post(f"{url}{LIVE_PATH}", content=raw, timeout=10,
                           headers={ "X-WF-Net-Auth": header, "Content-Type": "application/json" })
    return response.json().get("results") or []


def browser_resilience(base, bundle: dict, anchor: str, operators: dict, now: datetime) -> dict | None:
    node = shutil.which("node") or os.environ.get("NODE")
    if node is None:
        candidate = Path(webfluid.__file__).resolve().parent / "surface" / "dist" / "node" / "node.exe"
        node = str(candidate) if candidate.is_file() else None
    if node is None: return None
    sample, script = base / "resilience.json", base / "resilience.mjs"
    sample.write_text(json.dumps({ "bundle": bundle, "anchor": anchor, "operators": operators,
                                   "now": network.now_ts(now) }), encoding="utf-8")
    script.write_text(EVALUATE, encoding="utf-8")
    output = subprocess.run([node, "--disable-warning=MODULE_TYPELESS_PACKAGE_JSON", str(script),
                             str(ADDITIVE / "static" / "js" / "verifier.js"), str(sample)],
                            capture_output=True, text=True, timeout=60)
    assert output.returncode == 0, output.stderr
    return json.loads(output.stdout.strip().splitlines()[-1])


def launch(prefix: str, extra: str):
    base = workspace(prefix)
    names = ("primary",) + SECONDARIES + (extra,)
    ports = { name: free_port() for name in names }
    urls = { name: f"http://127.0.0.1:{port}" for name, port in ports.items() }
    nodes = { "primary": peer_node(base, "primary", ports["primary"], dict(COMMON, IS_MASTER=True, JOIN_MASTER=None,
                                   PEERING_PUBLIC_URL=urls["primary"], NETWORK_NAME="fallback",
                                   LEGAL=legal("Primary Fallback"), **FALLBACK)) }
    for name, upstream in (("a", "primary"), ("b", "primary"), ("c", "a")):
        nodes[name] = peer_node(base, name, ports[name], dict(COMMON, IS_MASTER=True, JOIN_MASTER=urls[upstream],
                                PEERING_PUBLIC_URL=urls[name], LEGAL=legal(f"Secondary {name.upper()}")))
    if extra == "app": nodes["app"] = app_node(base, "app", ports["app"], urls["b"])
    else:
        nodes["peer"] = peer_node(base, "peer", ports["peer"], dict(COMMON, JOIN_MASTER=urls["b"]))
        nodes["peer"].url = None
    started = []
    try:
        for name in names:
            started.append(nodes[name].start())
            if name in ("primary",) + SECONDARIES:
                wait(f"{name} up", lambda name=name: (get(f"{urls[name]}/api/v1/status") or {}).get("network"),
                     list(nodes.values()), 90)
        yield { "nodes": nodes, "urls": urls, "base": base }
    finally:
        for node in reversed(started): node.stop()
        if os.environ.get("PEERING_E2E_KEEP") != "1": shutil.rmtree(base, ignore_errors=True)


@pytest.fixture
def mesh():
    yield from launch("peering-fallback-", "peer")


@pytest.fixture
def deviation():
    if not ADDITIVE.is_dir(): pytest.skip(f"peering Additive not found at {ADDITIVE}")
    yield from launch("peering-deviation-", "app")


@pytest.fixture
def failover():
    if not ADDITIVE.is_dir(): pytest.skip(f"peering Additive not found at {ADDITIVE}")
    yield from launch("peering-failover-", "app")


def test_primary_loss_election_silent_fallback_reelection_and_return(mesh):
    nodes, urls = mesh["nodes"], mesh["urls"]
    everyone = list(nodes.values())
    secondaries = { name: urls[name] for name in SECONDARIES }

    wait("secondaries aligned with the announced fallback configuration", lambda: aligned(secondaries), everyone, 120)
    assert resilience(urls["a"])["status"] == "stable"
    nodes["primary"].stop()

    first = wait("one fallback primary elected by all secondaries", lambda: elected(secondaries), everyone, 120)
    assert all(outage(url)["round"] == 1 for url in secondaries.values())
    wait("the default peer follows the fallback clock", lambda: (lambda link: link.get("path") in ("ok", "fallback"))(
        ((get(f"{urls['peer']}/api/v1/status") or {}).get("live") or {}).get("link") or {}), everyone, 60)
    others = [name for name in SECONDARIES if name != first]
    assert resilience(urls[others[0]])["status"] == "fallback"

    excluded = outage(urls[first])["fallback"]
    nodes[first].stop()

    def reelected():
        states = { name: outage(urls[name]) for name in others }
        leaders = [name for name, state in states.items() if state.get("state") == "fallback"]
        if len(leaders) != 1: return None
        settled = all(state.get("round") == 2 and excluded in (state.get("excluded") or []) for state in states.values())
        return leaders[0] if settled else None

    second = wait("the silent fallback is rejected and a new one elected", reelected, everyone, 150)
    assert second != first
    flags = resilience(urls[second]).get("flags") or []
    assert "FALLBACK_REJECTED" in flags and "FALLBACK_ACTIVE" in flags

    nodes["primary"].start()
    wait("every running secondary follows the returned primary", lambda: all(
        outage(urls[name]).get("state") == "normal" and fallback(urls[name]).get("history") for name in others),
         everyone, 120)
    nodes[first].start()
    wait("the restarted first fallback steps down", lambda: outage(urls[first]).get("state") == "normal", everyone, 120)
    result = wait("the primary seals the outage records", lambda: (lambda data: data if data.get("sealed") else None)(
        resilience(urls["primary"])), everyone, 120)
    assert result["status"] in ("recovered", "degraded") and result["primary"]["returned_at"]
    assert result["fallback"]["end"] == "primary-returned" and result["secondaries_at_outage"]["participants"] == 3
    assert "FALLBACK_REJECTED" in result["flags"] and not result["config_changed_after_return"]
    assert result["excluded"][0]["node"] == excluded and result["roster"]["size"] == 3


def test_a_deviating_fallback_is_proven_rejected_replaced_and_its_records_sealed(deviation):
    nodes, urls, base = deviation["nodes"], deviation["urls"], deviation["base"]
    everyone = list(nodes.values())
    secondaries = { name: urls[name] for name in SECONDARIES }

    wait("secondaries aligned with the announced fallback configuration", lambda: aligned(secondaries), everyone, 120)
    apps = wait("the application is admitted on the primary and its master", lambda: all(
        len((get(f"{urls[name]}/api/v1/apps") or {}).get("items") or []) == 1 for name in ("primary", "b"))
        and get(f"{urls['primary']}/api/v1/apps"), everyone, 120)
    app = apps["items"][0]["app"]
    genesis = get(f"{urls['primary']}/api/v1/net/genesis")
    net, primary = genesis["net"], genesis["genesis"]["body"]["primary"]
    ids = { name: get(f"{url}/api/v1/net/node")["body"]["by"] for name, url in secondaries.items() }
    before = { network.object_id(entry["block"]) for entry in
               (get(f"{urls['primary']}/api/v1/net/blocks?from=1&limit=200") or {}).get("blocks") or [] }
    nodes["primary"].stop()

    first = wait("one fallback primary elected by all secondaries", lambda: elected(secondaries), everyone, 120)
    followers = [name for name in SECONDARIES if name != first]
    state = outage(urls[followers[0]])
    anchor, claim, n = state["anchor"], state["claim"], state["round"]
    pending = httpx2.post(f"{urls['app']}/test/event", json={ "ns": "test", "type": "test:mint", "commit": "e" * 64 },
                          timeout=10).json()
    assert pending["status"] == "submitted"

    signer = Signer(b64decode((nodes[first].root / "keys" / "node.key").read_text(encoding="ascii").strip()))
    assert signer.fingerprint == ids[first]
    deviating = live.sign(signer, live.FALLBACK_TICK_CONTEXT, {
        "net": net, "to": live.EVERYONE, "seq": 1, "boot": "deviation-e2e",
        "interval": fallback(urls[first])["last_tick"]["interval"] + 5,
        "round": { "anchor": anchor, "n": n }, "claim": claim, "policy": fallback(urls[first])["policy"],
        "ts": network.now_ts()
    })
    delivered = [inject(urls[name], ids[name], net, signer, deviating) for name in followers]
    assert delivered[0] == ["accepted"] and all(item in (["accepted"], ["duplicate"]) for item in delivered)

    def replaced():
        states = { name: outage(urls[name]) for name in followers }
        leaders = [name for name, item in states.items() if item.get("state") == "fallback"]
        settled = all(item.get("round") == n + 1 and ids[first] in (item.get("excluded") or [])
                      for item in states.values())
        return leaders[0] if len(leaders) == 1 and settled else None

    second = wait("the proven deviation reaches the rejection quorum and a new fallback is elected", replaced,
                  everyone, 120)
    wait("the rejected fallback steps down and follows without standing", lambda: (lambda item: item.get("round") == n + 1
         and item.get("state") != "fallback" and ids[first] in (item.get("excluded") or []))(outage(urls[first]))
         and not fallback(urls[first]).get("ticking"), everyone, 120)
    during = resilience(urls[second])
    assert during["status"] == "fallback" and { "FALLBACK_ACTIVE", "FALLBACK_DEVIATED", "FALLBACK_REJECTED" } <= set(
        during["flags"])
    assert during["fallback"]["node"] == ids[second] and during["fallback"]["round"] == n + 1
    assert during["excluded"] == [{ "node": ids[first], "round": n, "reason": "rejected" }]
    proven = [item for item in during["deviations"] if item["proven"]]
    assert { item["by"] for item in proven } == { ids[name] for name in followers }
    assert { item["reason"] for item in proven } == { "CONFIG_DEVIATION" } and all(item["node"] == ids[first]
                                                                                    for item in proven)
    receipt = get(f"{urls['b']}/api/v1/net/receipts/{pending['event_id']}") or {}
    assert receipt.get("status") == "submitted" and receipt.get("block") is None

    nodes["primary"].start()
    wait("every secondary follows the returned primary", lambda: all(
        outage(urls[name]).get("state") == "normal" and fallback(urls[name]).get("history") for name in SECONDARIES),
         everyone, 120)
    result = wait("the primary seals the outage records", lambda: (lambda data: data if data.get("sealed") else None)(
        resilience(urls["primary"])), everyone, 150)
    receipt = wait("the event submitted during the outage is sequenced by the returned primary", lambda: (
        lambda data: data if data and data.get("status") in ("included", "witnessed") else None)(
        get(f"{urls['primary']}/api/v1/net/receipts/{pending['event_id']}")), everyone, 120)

    assert result["status"] == "degraded"
    assert { "PRIMARY_OUTAGE", "FALLBACK_DEVIATED", "FALLBACK_REJECTED" } <= set(result["flags"])
    assert not { "FALLBACK_ACTIVE", "NO_FALLBACK", "FALLBACK_INVALID", "CONFIG_CHANGED_AFTER_RETURN",
                 "RECORDS_WITHHELD" } & set(result["flags"])
    assert not result["config_changed_after_return"] and not result["changes"] and not result["withheld"]
    assert result["roster"] == { "size": 3, "nodes": sorted(ids.values()) }
    assert [entry["round"] for entry in result["electorate"]] == [n, n + 1]
    assert result["electorate"][0]["participants"] == sorted(ids.values())
    assert result["electorate"][1]["participants"] == sorted(ids[name] for name in followers)
    assert result["electorate"][1]["excluded"] == [ids[first]] and all(entry["majority"]
                                                                        for entry in result["electorate"])
    assert result["excluded"] == [{ "node": ids[first], "round": n, "reason": "rejected" }]
    assert [member["node"] for member in result["members"]] == sorted(ids.values())
    names = { ids[name]: f"Secondary {name.upper()}" for name in SECONDARIES }
    for member in result["members"]:
        assert member["group"] is None and (member["declared"] is None or member["declared"]["name"] == names[
            member["node"]])

    incident = result["incidents"][-1]
    last, returned = parse(result["primary"]["last_tick"]["ts"]), parse(result["primary"]["returned_at"])
    detected = parse(incident["detected_at"])
    assert incident["anchor"] == anchor and detected - last >= timedelta(seconds=30) and returned > detected
    rejected = next(item for item in incident["fallbacks"] if item["node"] == ids[first])
    replacement = next(item for item in incident["fallbacks"] if item["round"] == n + 1)
    assert rejected["round"] == n and rejected["rejected"] and rejected["end"] == "rejected"
    assert rejected["until"] == rejected["rejected_at"] and rejected["rejections"] == rejected["quorum"] == 2
    assert detected <= parse(rejected["since"]) <= parse(rejected["rejected_at"]) <= parse(replacement["since"])
    assert replacement["node"] == ids[second] and not replacement["rejected"]
    assert replacement["end"] == "primary-returned" and replacement["until"] == result["primary"]["returned_at"]
    assert parse(replacement["since"]) < returned and returned - last >= timedelta(seconds=30)
    for item in incident["deviations"]:
        assert parse(rejected["since"]) <= parse(item["detected_at"]) <= parse(rejected["rejected_at"])

    def chained():
        found = [entry["block"] for entry in get(f"{urls['primary']}/api/v1/net/blocks?from=1&limit=200")["blocks"]]
        stored = objects(urls["primary"])
        outage_records = { network.object_id(obj) for obj in stored
                           if obj["t"] in network.RECORD_CONTEXTS and obj["body"]["round"]["anchor"] == anchor }
        anchored = { identifier for block in found if block["t"] == network.BLOCK_V2_CONTEXT
                     for identifier in block["body"]["records"] }
        return (found, stored, outage_records) if outage_records and outage_records <= anchored else None

    blocks, raw, records = wait("every record of the outage sealed in a primary block", chained, everyone, 120)
    assert len(records) >= incident["records"]
    assert all(block["key"] == primary["key"] and block["body"]["by"] == primary["node"] for block in blocks)
    assert [block["body"]["height"] for block in blocks] == list(range(1, len(blocks) + 1))
    assert not any(last < parse(block["body"]["ts"]) < returned for block in blocks)
    assert not any(obj["t"] in network.PRIMARY_CONTEXTS and obj["key"] != primary["key"] for obj in raw)
    sequenced = receipt["block"]
    assert sequenced["key"] == primary["key"] and network.object_id(sequenced) not in before
    assert sequenced["body"]["height"] == receipt["position"]["height"] and parse(sequenced["body"]["ts"]) >= returned
    assert network.object_id(sequenced) in { network.object_id(block) for block in blocks }

    bundle = get(f"{urls['primary']}/api/v1/apps/{app}/evidence")
    operators = { "org-a": [ids["a"]], "org-bc": [ids["b"], ids["c"]] }
    now = datetime.now(UTC)
    verdict = evidence.evaluate(bundle, net, operators, now)["resilience"]
    assert verdict["excluded"] == result["excluded"] and verdict["roster"] == result["roster"]
    assert { member["node"]: member["group"] for member in verdict["members"] } == {
        ids["a"]: "org-a", ids["b"]: "org-bc", ids["c"]: "org-bc" }
    assert verdict["fallback"]["group"] == ("org-a" if second == "a" else "org-bc")
    assert { "FALLBACK_DEVIATED", "FALLBACK_REJECTED" } <= set(verdict["flags"]) and verdict["sealed"]
    web = browser_resilience(base, bundle, net, operators, now)
    if web is not None: assert web == json.loads(json.dumps(verdict))


def test_an_application_moves_to_a_known_master_when_its_master_fails(failover):
    nodes, urls = failover["nodes"], failover["urls"]
    everyone = list(nodes.values())
    secondaries = { name: urls[name] for name in SECONDARIES }

    def app() -> dict:
        return get(f"{urls['app']}/peering/api/v1/net/status") or {}

    wait("secondaries aligned with the announced fallback configuration", lambda: aligned(secondaries), everyone, 120)
    wait("the application is live at B and knows the announced threshold", lambda: (lambda data: data.get("master")
         == urls["b"] and (data.get("link") or {}).get("state") in ("live", "active")
         and ((data.get("link") or {}).get("known") or {}).get("after") == 30)(app()), everyone, 120)
    nodes["b"].stop()

    moved = wait("the application moves to another master on its own", lambda: (lambda data: data if data.get(
        "master") not in (None, urls["b"]) and (data.get("link") or {}).get("state") in ("live", "active") else None)(
        app()), everyone, 150)
    link, record = moved["link"], moved["link"]["last_failover"]
    assert link["override"]["reason"] == "failover" and link["configured"] == urls["b"]
    assert moved["master"] in (urls["primary"], urls["a"], urls["c"]) and moved["entry"]["url"] == moved["master"]
    assert record["from"]["url"] == urls["b"] and record["to"]["url"] == moved["master"] and record["after"] == 30
    assert record["tried"][-1] == { "url": moved["master"], "problem": None }
    assert all(item["url"] != urls["b"] for item in record["tried"])

    answer = httpx2.post(f"{urls['app']}/test/event", json={ "ns": "test", "type": "test:mint", "commit": "f" * 64 },
                         timeout=10).json()
    assert answer["status"] == "submitted"
    wait("the event submitted through the new master is sequenced", lambda: (
        lambda data: data if data and data.get("status") in ("included", "witnessed") else None)(
        get(f"{urls['primary']}/api/v1/net/receipts/{answer['event_id']}")), everyone, 120)
