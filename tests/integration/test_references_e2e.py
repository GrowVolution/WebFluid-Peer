from pathlib import Path
import hashlib, httpx2, json, os, pytest, shutil, time
from test_network_e2e import app_node, free_port, get, legal, peer_node, wait, workspace

pytestmark = pytest.mark.skipif(os.environ.get("PEERING_E2E") != "1", reason="set PEERING_E2E=1 to run the "
                                                                                  "multi-process network test")

HOSTS = ["reference.invalid"]
CHAIN = ("a", "b", "peer")


def pinned(tag: str, name: str = "manifest") -> str:
    return f"https://reference.invalid/e2e/{tag * 40}/{name}.json"


FIRST = { "e2e_widget": pinned("a"), "e2e_other": pinned("a", "other") }
SECOND = { "e2e_widget": pinned("b") }
LOCAL = {
    "a": { "e2e_widget": "https://reference.invalid/secondary-a/main/manifest.json", "e2e_local_a": pinned("c") },
    "b": { "e2e_widget": pinned("d"), "e2e_local_b": pinned("d") },
    "peer": { "e2e_widget": pinned("e"), "e2e_other": pinned("e") }
}


def configure(node, references: dict):
    path = node.root / "fluid" / "_my_config.py"
    lines = [line for line in path.read_text(encoding="utf-8").splitlines()
             if not line.strip().startswith("PEERING_TRUSTED_REFERENCES")]
    lines.append(f"    PEERING_TRUSTED_REFERENCES = {references!r}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def remove(path: Path):
    for _ in range(30):
        try:
            path.unlink()
            return
        except PermissionError: time.sleep(1)
    path.unlink()


def status(url: str) -> dict | None:
    return get(f"{url}/api/v1/status")


def objects(url: str) -> list[dict]:
    out, cursor = [], 0
    while True:
        page = get(f"{url}/api/v1/net/objects?after={cursor}&limit=200")
        if not page: return out
        out += [item["object"] for item in page["objects"]]
        if not page["more"]: return out
        cursor = page["next"]


@pytest.fixture(scope="module")
def chain():
    base = workspace("peering-refs-")
    ports = { name: free_port() for name in ("primary", "a", "b", "peer", "app") }
    urls = { name: f"http://127.0.0.1:{port}" for name, port in ports.items() }
    common = { "PEERING_REFERENCE_HOSTS": HOSTS }
    nodes = {
        "primary": peer_node(base, "primary", ports["primary"], dict(common, IS_MASTER=True, JOIN_MASTER=None,
                                                                     PEERING_PUBLIC_URL=urls["primary"],
                                                                     NETWORK_NAME="refs",
                                                                     PEERING_TRUSTED_REFERENCES=FIRST,
                                                                     LEGAL=legal("Primary Beispiel"))),
        "a": peer_node(base, "a", ports["a"], dict(common, IS_MASTER=True, JOIN_MASTER=urls["primary"],
                                                   PEERING_PUBLIC_URL=urls["a"], PEERING_TRUSTED_REFERENCES=LOCAL["a"],
                                                   LEGAL=legal("Sekundär A"))),
        "b": peer_node(base, "b", ports["b"], dict(common, IS_MASTER=True, JOIN_MASTER=urls["a"],
                                                   PEERING_PUBLIC_URL=urls["b"], PEERING_TRUSTED_REFERENCES=LOCAL["b"],
                                                   LEGAL=legal("Sekundär B"))),
        "peer": peer_node(base, "peer", ports["peer"], dict(common, JOIN_MASTER=urls["b"],
                                                            PEERING_TRUSTED_REFERENCES=LOCAL["peer"])),
        "app": app_node(base, "app", ports["app"], urls["b"])
    }
    started = []
    try:
        for name in ("primary", "a", "b", "peer", "app"):
            started.append(nodes[name].start())
            if name in ("primary", "a", "b"): time.sleep(3)
        yield { "nodes": nodes, "urls": urls, "base": base, "seen": {} }
    finally:
        for node in reversed(started): node.stop()
        if os.environ.get("PEERING_E2E_KEEP") != "1": shutil.rmtree(base, ignore_errors=True)


def converge(chain: dict, label: str, references: dict) -> dict:
    nodes, urls = chain["nodes"], chain["urls"]
    everyone = list(nodes.values())

    def check():
        head = (status(urls["primary"]) or {}).get("references") or {}
        if head.get("origin") != "primary" or head.get("references") != references: return None
        out = { "primary": head }
        for name in CHAIN:
            data = (status(urls[name]) or {}).get("references") or {}
            if data.get("policy") != head["policy"]: return None
            out[name] = data
        return out

    found = wait(label, check, everyone)
    assert found["primary"]["local"] == { "configured": len(references), "effect": "source", "reason": None }
    assert found["primary"]["via"]["source"] == "self"
    for name in CHAIN:
        data = found[name]
        assert data["origin"] == "primary" and data["seq"] == found["primary"]["seq"]
        assert data["references"] == references and data["count"] == len(references)
        assert data["signer"] == chain["ids"]["primary"]
        assert data["local"] == { "configured": len(LOCAL[name]), "effect": "ignored", "reason": None }
    assert found["a"]["via"]["node"] == chain["ids"]["primary"]
    assert found["b"]["via"]["node"] in (chain["ids"]["primary"], chain["ids"]["a"])
    assert found["peer"]["via"]["node"] == chain["ids"]["b"]
    return found


def attested(chain: dict, label: str, policy: str) -> dict:
    urls, ids = chain["urls"], chain["ids"]

    def check():
        items = [item for item in objects(urls["b"]) if item["t"] == "wf-net-attest-v2"
                 and item["body"]["artifact"]["id"] == "e2e_widget"]
        signers = { item["body"]["by"] for item in items if item["body"]["artifact"]["policy"] == policy }
        return items if { ids["peer"], ids["b"] } <= signers else None

    items = wait(label, check, list(chain["nodes"].values()))
    for item in items:
        assert item["body"]["artifact"]["reference"] is None
        assert item["body"]["artifact"]["status"] not in ("verified", "outdated", "reference-mismatch")
    return items


def restart_primary(chain: dict, references: dict):
    node = chain["nodes"]["primary"]
    node.stop()
    configure(node, references)
    node.start()


def test_primary_set_reaches_every_hop_and_local_sets_are_ignored(chain):
    urls = chain["urls"]
    everyone = list(chain["nodes"].values())
    net = wait("primary genesis", lambda: get(f"{urls['primary']}/api/v1/net/genesis"), everyone)["net"]
    ids = { name: wait(f"{name} bound", lambda name=name: (lambda data: data["node"] if data and data["network"] == net
                                                              else None)(status(urls[name])), everyone)
            for name in ("primary",) + CHAIN }
    chain["ids"] = dict(ids, net=net)
    found = converge(chain, "first primary set on every hop", FIRST)
    chain["seen"]["first"] = found["primary"]
    answer = httpx2.post(f"{urls['app']}/test/artifact", json={ "record": {
        "id": "e2e_widget", "additive": "e2e", "type": "script", "hash": hashlib.sha256(b"console.log(1)\n").hexdigest(),
        "url": "/test/selective.js", "served": True, "version": "v1"
    } }, timeout=10).json()
    assert answer["changed"] is True
    attested(chain, "attestations under the first set", found["primary"]["policy"])


def test_replacing_and_removing_a_reference_propagates_and_history_keeps_provenance(chain):
    from wf_peering.protocol import evidence, network
    urls, first = chain["urls"], chain["seen"]["first"]
    restart_primary(chain, SECOND)
    found = converge(chain, "replaced and removed reference on every hop", SECOND)
    second = found["primary"]
    assert second["seq"] == first["seq"] + 1
    chain["seen"]["second"] = second
    items = attested(chain, "attestations under the second set", second["policy"])
    policies = get(f"{urls['b']}/api/v1/net/policy")["policies"]
    genesis = get(f"{urls['b']}/api/v1/net/genesis")["genesis"]
    current, _, _, links = network.policy_chain(genesis["body"], policies)
    assert current["id"] == second["policy"] and links[first["policy"]] == first["seq"]
    old = [item for item in items if item["body"]["artifact"]["policy"] == first["policy"]]
    assert old, "attestations issued under the first set stay in the store"
    assert evidence.provenance(old[0]["body"]["artifact"], current, links) == ("superseded", first["seq"])
    app = next(item["body"]["app"] for item in items)
    bundle = get(f"{urls['b']}/api/v1/apps/{app}/evidence")
    verdict = evidence.evaluate(bundle, chain["ids"]["net"])
    assert verdict["policy"]["references"] == SECOND and verdict["policy"]["seq"] == second["seq"]
    assert { entry["provenance"] for entry in verdict["artifacts"] } <= { "primary", "superseded" }


def test_an_empty_primary_set_means_no_references(chain):
    restart_primary(chain, {})
    found = converge(chain, "empty primary set on every hop", {})
    assert found["primary"]["seq"] == chain["seen"]["second"]["seq"] + 1
    chain["seen"]["empty"] = found["primary"]
    attested(chain, "attestations under the empty set", found["primary"]["policy"])


def test_a_secondary_cannot_author_or_relay_its_own_set(chain):
    from wf_peering.protocol import network
    from wf_peering.protocol.canonical import canonical
    from wf_peering.protocol.signing import Signer, b64decode
    urls, ids, empty = chain["urls"], chain["ids"], chain["seen"]["empty"]
    seed = (chain["nodes"]["a"].root / "keys" / "node.key").read_text(encoding="ascii").strip()
    secondary = Signer(b64decode(seed))
    assert secondary.fingerprint == ids["a"]
    forged = network.sign(secondary, network.POLICY_V2_CONTEXT, {
        "net": ids["net"], "seq": empty["seq"] + 1, "prev": empty["policy"], "inactive_days": 30,
        "attest_max_age": 26 * 3600, "min_groups": 2, "references": LOCAL["a"], "ts": network.now_ts()
    })
    raw = canonical({ "attestations": [forged] })
    header = network.request_header(secondary, ids["net"], ids["b"], "POST", "/api/v1/net/attest", raw,
                                    os.urandom(12).hex())
    answer = httpx2.post(f"{urls['b']}/api/v1/net/attest", content=raw, headers={ "X-WF-Net-Auth": header },
                         timeout=10).json()
    assert answer["results"][0]["status"] == "ROLE_NOT_ALLOWED"
    time.sleep(4)
    for name in CHAIN:
        data = status(urls[name])["references"]
        assert data["policy"] == empty["policy"] and data["references"] == {}
    assert network.object_id(forged) not in { network.object_id(item) for item in objects(urls["b"]) }


def test_reconnect_and_restart_reuse_only_the_verified_set(chain):
    nodes, urls, empty = chain["nodes"], chain["urls"], chain["seen"]["empty"]
    everyone = list(nodes.values())
    nodes["primary"].stop()
    nodes["b"].stop()
    nodes["b"].start()
    wait("secondary B back while the primary is away", lambda: status(urls["b"]), everyone)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        for name in CHAIN:
            data = (status(urls[name]) or {}).get("references")
            if data is None: continue
            assert data["origin"] == "primary" and data["policy"] == empty["policy"], (name, data)
            assert data["local"]["effect"] == "ignored"
        time.sleep(1)
    configure(nodes["primary"], FIRST)
    nodes["primary"].start()
    recovered = converge(chain, "recovery update after the reconnect", FIRST)
    assert recovered["primary"]["seq"] == empty["seq"] + 1
    peer = nodes["peer"]
    peer.stop()
    for path in peer.root.glob("node.db*"): remove(path)
    peer.start()
    observed = []

    def back():
        data = (status(urls["peer"]) or {}).get("references")
        if data is None: return None
        observed.append(data)
        return data if data["policy"] == recovered["primary"]["policy"] else None

    wait("default peer with an empty database learns the set again", back, everyone)
    for data in observed:
        assert data["origin"] in ("none", "primary") and data["local"]["effect"] == "ignored"
        if data["origin"] == "none": assert data["references"] is None and data["policy"] is None
        else: assert data["references"] == FIRST
