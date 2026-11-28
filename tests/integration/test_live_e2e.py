from pathlib import Path
import asyncio, datetime, os, pytest, shutil, time

from test_network_e2e import LAUNCH_TLS, free_port, get, legal, peer_node, app_node, wait, workspace

pytestmark = pytest.mark.skipif(os.environ.get("PEERING_E2E") != "1", reason="set PEERING_E2E=1 to run the "
                                                                                  "multi-process live test")

INACTIVE_HOURS = 0.005
LOCATIONS = {
    "primary": { "lat": 52.5, "lon": 13.4, "country": "DE" },
    "a": { "lat": 48.1, "lon": 11.6, "country": "DE" },
    "b": { "lat": 53.6, "lon": 10.0, "country": "DE" },
    "peer": { "lat": 53.5, "lon": 10.1, "country": "DE" },
    "app": { "lat": 48.1, "lon": 11.5, "country": "DE" }
}


def pki(base: Path) -> tuple[Path, Path, Path]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID
    import ipaddress
    now = datetime.datetime.now(datetime.UTC)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "peering live test ca")])
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name).public_key(ca_key.public_key())
          .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(days=1))
          .not_valid_after(now + datetime.timedelta(days=7))
          .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
          .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=False,
                                       data_encipherment=False, key_agreement=False, key_cert_sign=True,
                                       crl_sign=True, encipher_only=False, decipher_only=False), critical=True)
          .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
          .sign(ca_key, hashes.SHA256()))
    key = ec.generate_private_key(ec.SECP256R1())
    leaf = (x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
            .issuer_name(ca_name).public_key(key.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1)).not_valid_after(now + datetime.timedelta(days=7))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost"),
                                                        x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
                           critical=False)
            .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False)
            .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(ca_key, hashes.SHA256()))
    paths = base / "ca.pem", base / "leaf.pem", base / "leaf.key"
    paths[0].write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    paths[1].write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    paths[2].write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                           serialization.NoEncryption()))
    return paths


def status(url: str) -> dict:
    import httpx2
    try:
        response = httpx2.get(f"{url}/api/v1/status", timeout=5, verify=str(CA["path"])) if url.startswith("https") \
            else httpx2.get(f"{url}/api/v1/status", timeout=5)
        return response.json() if response.status_code == 200 else {}
    except (httpx2.HTTPError, ValueError):
        return {}


def live(url: str) -> dict:
    return status(url).get("live") or {}


def roles(url: str) -> dict:
    return (live(url).get("liveness") or {}).get("roles") or {}


CA = {}


@pytest.fixture(scope="module")
def mesh():
    base = workspace("peering-live-")
    ca, cert, key = pki(base)
    CA["path"] = ca
    ports = { name: free_port() for name in ("primary", "a", "b", "peer", "app") }
    urls = { name: f"http://127.0.0.1:{port}" for name, port in ports.items() }
    urls["primary"] = f"https://localhost:{ports['primary']}"
    common = { "PEERING_INACTIVE_HOURS": INACTIVE_HOURS, "PEERING_RECONNECT_MAX": 4, "PEERING_WORK_TIMEOUT": 4 }
    nodes = {
        "primary": peer_node(base, "primary", ports["primary"], dict(common, IS_MASTER=True, JOIN_MASTER=None,
                             PEERING_PUBLIC_URL=urls["primary"], NETWORK_NAME="live", LEGAL=legal("Primary Live"),
                             PEERING_LOCATION=LOCATIONS["primary"])),
        "a": peer_node(base, "a", ports["a"], dict(common, IS_MASTER=True, JOIN_MASTER=urls["primary"],
                       PEERING_PUBLIC_URL=urls["a"], LEGAL=legal("A Live"), PEERING_LOCATION=LOCATIONS["a"])),
        "b": peer_node(base, "b", ports["b"], dict(common, IS_MASTER=True, JOIN_MASTER=urls["a"],
                       PEERING_PUBLIC_URL=urls["b"], LEGAL=legal("B Live"), PEERING_LOCATION=LOCATIONS["b"])),
        "peer": peer_node(base, "peer", ports["peer"], dict(common, JOIN_MASTER=urls["b"],
                          PEERING_LOCATION=LOCATIONS["peer"])),
        "app": app_node(base, "app", ports["app"], urls["primary"], { "PEERING_LOCATION": LOCATIONS["app"],
                                                                       "PEERING_RECONNECT_MAX": 4 })
    }
    (nodes["primary"].root / "launch_tls.py").write_text(LAUNCH_TLS, encoding="utf-8")
    nodes["primary"].script = "launch_tls.py"
    nodes["primary"].extra = { "TLS_CERT": str(cert), "TLS_KEY": str(key) }
    for node in nodes.values(): node.extra["SSL_CERT_FILE"] = str(ca)
    started = []
    try:
        for name in ("primary", "a", "b", "peer", "app"):
            started.append(nodes[name].start())
            if name in ("primary", "a", "b"):
                wait(f"{name} up", lambda name=name: status(urls[name]).get("network"), list(nodes.values()), 90)
        yield { "nodes": nodes, "urls": urls, "base": base }
    finally:
        for node in reversed(started): node.stop()
        if os.environ.get("PEERING_E2E_KEEP") != "1": shutil.rmtree(base, ignore_errors=True)


def test_ticks_go_down_and_acknowledgements_up_through_three_hops(mesh):
    urls, everyone = mesh["urls"], list(mesh["nodes"].values())
    a = wait("secondary A live over wss", lambda: (lambda link: link if link.get("state") == "live" else None)(
        live(urls["a"]).get("link") or {}), everyone)
    assert a["target"].startswith("https://localhost:") and a["path"] == "ok"
    wait("secondary B live behind A", lambda: (live(urls["b"]).get("link") or {}).get("state") == "live", everyone)
    peer = wait("default peer receives ticks through three hops", lambda: (lambda link: link if
                link.get("state") == "live" and link.get("path") == "ok" else None)(
        live(urls["peer"]).get("link") or {}), everyone)
    assert peer["target"] == urls["b"]
    found = wait("the primary sees the peer's acknowledgement", lambda: (lambda values: values if
                 (values.get("peer") or {}).get("alive") == 1 and (values.get("master") or {}).get("alive") == 2
                 else None)(roles(urls["primary"])), everyone)
    assert found["peer"]["removed"] == 0
    first = (live(urls["b"]).get("liveness") or {}).get("tick")
    wait("ticks keep advancing at B", lambda: ((live(urls["b"]).get("liveness") or {}).get("tick") or 0) > first + 1,
         everyone)
    assert (live(urls["b"]).get("hub") or {}).get("sessions") == { "peer": 1 }


def test_application_is_redirected_to_the_nearest_master(mesh):
    urls, everyone = mesh["urls"], list(mesh["nodes"].values())
    link = wait("app redirected from the primary to A", lambda: (lambda data: data if data.get("master") == urls["a"]
                and (data.get("link") or {}).get("state") in ("live", "active") else None)(
        get(f"{urls['app']}/peering/api/v1/net/status") or {}), everyone)
    assert link["link"]["override"]["reason"] == "distance" and link["link"]["configured"] == urls["primary"]
    assert link["entry"]["url"] == urls["a"]
    decisions = live(urls["primary"]).get("redirects") or []
    assert any(item["reason"] == "distance" for item in decisions)
    wait("A counts the application once", lambda: (live(urls["a"]).get("hub") or {}).get("sessions", {}).get("app")
         == 1 and (roles(urls["primary"]).get("app") or {}).get("alive") == 1, everyone)


def test_block_work_goes_to_the_live_default_peer(mesh):
    import httpx2
    urls, everyone = mesh["urls"], list(mesh["nodes"].values())
    wait("app live", lambda: ((get(f"{urls['app']}/peering/api/v1/net/status") or {}).get("link") or {}).get("state")
         in ("live", "active"), everyone)
    answer = httpx2.post(f"{urls['app']}/test/event", json={ "ns": "test", "type": "test:mint", "commit": "1" * 64 },
                         timeout=10).json()
    assert answer["status"] == "submitted"
    peer = status(urls["peer"])["node"]
    work = wait("block sealed with the peer's result", lambda: (lambda data: data if any(
        peer in item["workers"] and item["sealed"] for item in data.get("recent") or []) else None)(
        live(urls["primary"]).get("work") or {}), everyone)
    assert work["assigned"].get(peer, 0) >= 1 and not work["flagged"]
    receipt = wait("receipt included", lambda: (lambda data: data if data and data.get("status") in
                   ("included", "witnessed", "declared") else None)(
        get(f"{urls['a']}/api/v1/net/receipts/{answer['event_id']}")), everyone)
    assert receipt["position"]["height"] >= 1


def test_forged_and_anonymous_socket_traffic_changes_nothing(mesh):
    import httpx2, ssl
    from wf_peering.protocol import live as protocol, network
    from wf_peering.protocol.signing import Signer
    from wf_peering.settings import settings
    from wf_peering.utils.livesocket import LiveError, LiveSocket
    urls = mesh["urls"]
    node = status(urls["primary"])
    before = roles(urls["primary"])

    async def probe():
        settings.allow_insecure = True
        context = ssl.create_default_context(cafile=str(CA["path"]))
        async with httpx2.AsyncClient(verify=context, trust_env=False) as client:
            async with LiveSocket.connect(client, urls["primary"]) as socket:
                stranger = Signer.generate()
                body = { "net": node["network"], "to": node["node"], "role": "peer", "nonce": "n" * 24,
                         "boot": "boot-live-1", "location": None, "ts": network.now_ts() }
                hello = protocol.sign(stranger, protocol.HELLO_CONTEXT, body)
                outcomes = { "stranger": await socket.query("peering:live:hello", { "hello": hello }) }
                forged = dict(hello, sig=hello["sig"][:-4] + ("AAAA" if not hello["sig"].endswith("AAAA") else "BBBB"))
                outcomes["forged"] = await socket.query("peering:live:hello", { "hello": forged })
                outcomes["session"] = await socket.query("peering:live:send", {
                    "session": "guess", "messages": [{ "hops": 0, "message": hello }] })
                for kind, data in (("subscribe", "peering:live:guess"),
                                   ("trigger", { "event": "peering:live:guess", "data": {} }),
                                   ("request", { "query": "peering:unknown", "data": None })):
                    try: outcomes[kind] = await socket.request(kind, data)
                    except LiveError as exc: outcomes[kind] = exc.detail
                return outcomes

    outcomes = asyncio.run(probe())
    assert outcomes["stranger"] == { "error": "NOT_A_MEMBER" }
    assert outcomes["forged"] == { "error": "INVALID_SIGNATURE" }
    assert outcomes["session"] == { "error": "UNKNOWN_SESSION" }
    assert "does not exist" in outcomes["subscribe"] and "does not exist" in outcomes["trigger"]
    assert "does not exist" in outcomes["request"]
    after = roles(urls["primary"])
    assert after.get("peer") == before.get("peer") and after.get("master") == before.get("master")


def test_recovery_with_a_missed_block_inactivity_and_return(mesh):
    import httpx2
    nodes, urls, everyone = mesh["nodes"], mesh["urls"], list(mesh["nodes"].values())
    peer = status(urls["peer"])["node"]
    nodes["peer"].stop()
    wait("primary sees the peer down", lambda: (roles(urls["primary"]).get("peer") or {}).get("alive") == 0, everyone)
    answer = httpx2.post(f"{urls['app']}/test/event", json={ "ns": "test", "type": "test:mint", "commit": "2" * 64 },
                         timeout=10).json()
    work = wait("block computed by masters without a live peer", lambda: (lambda data: data if any(
        item["sealed"] and peer not in item["workers"] for item in data.get("recent") or []) else None)(
        live(urls["primary"]).get("work") or {}), everyone)
    sealed = [item for item in work["recent"] if item["sealed"] and peer not in item["workers"]][-1]
    height = sealed["height"]
    wait("peer removed after the inactivity limit", lambda: (roles(urls["primary"]).get("peer") or {}).get("removed")
         == 1, everyone, 120)
    nodes["peer"].start()
    wait("peer catches up the missed block", lambda: (live(urls["peer"]).get("height") or 0) >= height
         and (live(urls["peer"]).get("link") or {}).get("state") == "live", everyone)
    back = wait("peer returns to the active set", lambda: (lambda data: data if (data.get("roles", {}).get("peer")
                or {}).get("alive") == 1 and data.get("returned", 0) >= 1 else None)(
        live(urls["primary"]).get("liveness") or {}), everyone)
    assert back["roles"]["peer"]["removed"] == 0
    receipt = get(f"{urls['a']}/api/v1/net/receipts/{answer['event_id']}")
    assert receipt and receipt["position"]["height"] == height


def test_losing_the_path_to_the_primary_creates_no_second_clock(mesh):
    nodes, urls, everyone = mesh["nodes"], mesh["urls"], list(mesh["nodes"].values())
    wait("all live", lambda: (live(urls["peer"]).get("link") or {}).get("path") == "ok"
         and (live(urls["b"]).get("link") or {}).get("state") == "live", everyone)
    nodes["a"].stop()
    lost = wait("B lost its upstream, the peer lost the path to the primary", lambda: (lambda b, peer: (b, peer) if
                b.get("state") in ("retrying", "joining") and peer.get("state") == "live"
                and peer.get("path") == "primary-lost" else None)(live(urls["b"]).get("link") or {},
                                                                    live(urls["peer"]).get("link") or {}), everyone)
    frozen = (live(urls["b"]).get("liveness") or {}).get("tick")
    time.sleep(6)
    assert (live(urls["b"]).get("liveness") or {}).get("tick") == frozen
    assert lost[1]["connected"] is True
    primary = wait("primary: A down, B unreachable", lambda: (lambda values: values if
                   (values.get("master") or {}).get("alive") == 0 else None)(roles(urls["primary"])), everyone)
    assert primary["peer"]["alive"] == 0
    nodes["a"].start()
    wait("path restored", lambda: (live(urls["peer"]).get("link") or {}).get("path") == "ok"
         and (roles(urls["primary"]).get("master") or {}).get("alive") == 2, everyone, 120)
    after = (live(urls["b"]).get("liveness") or {}).get("tick")
    assert after > frozen
