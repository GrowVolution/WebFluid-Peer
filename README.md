# peering

> A WebFluid app — a master or a peer of a WebFluid peering network.

A peering network checks WebFluid applications from the outside so that nobody has to trust an
application's operator — the network does not even trust its own operators. This app is the node that
forms and serves the network:

| Started as           | Configuration                                          | Does                                                                                                                                                                                           |
|----------------------|--------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Primary master**   | `IS_MASTER = True`, `JOIN_MASTER = None`               | Founds the network (genesis, network id), sets its policy, sequences the event chain, admits members, serves the dashboard, the API and its legal pages.                                       |
| **Secondary master** | `IS_MASTER = True`, `JOIN_MASTER = "<master URL>"`     | Joins an existing network through any master, verifies and replicates everything itself, admits members, witnesses blocks, serves its own dashboard and legal pages.                           |
| **Default peer**     | `IS_MASTER = False` (default), `JOIN_MASTER = "<URL>"` | Joins through exactly one master and only makes outbound connections: replicates applications itself and sends signed observations through its master. No public URL, no UI, no join endpoint. |

Applications take part with the `peering` Additive (`PEERING_MASTER_URL`). Everything the roles must
do identically — protocols, verification, the verdict, the client — comes from the `wf-peering`
extension; its `PROTOCOL.md` is the normative wire protocol.

| This app (`fluid/`) | Job                                                                                                                                                                                                                                                                                                                                    |
|---------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `utils/topology.py` | Resolves `IS_MASTER`/`JOIN_MASTER` into primary, secondary or peer — and fails clearly on bad values.                                                                                                                                                                                                                                  |
| `utils/network.py`  | Founding and restoring the genesis, the primary's policy, challenges, join admission, request authentication.                                                                                                                                                                                                                          |
| `utils/store.py`    | The store of signed network objects: verification and authorization on receipt, paging for sync.                                                                                                                                                                                                                                       |
| `utils/link.py`     | Join, paged catch-up sync from masters, submitting a peer's attestations.                                                                                                                                                                                                                                                              |
| `utils/apps.py`     | Application registry, sightings, replication from the application's origin, attestations, evidence bundles, search, retention.                                                                                                                                                                                                         |
| `utils/chain.py`    | The event chain: submissions, block candidates and sealing (primary), witnesses (secondaries), receipts.                                                                                                                                                                                                                               |
| `services/`         | The live link: `PublicEventService` (outbound connection of secondaries and default peers), `LiveService` (verification and routing), `HeartbeatService` (the primary's clock, acknowledgements), `LivenessService` (alive, down, removed), `CapacityService` (CPU/RAM), `SpreadService` (redirects), `BlockWorkService` (block jobs). |
| `master/hub.py`     | `EventHubService`: the master's two public live queries, member sessions and channels on `/ws/events`.                                                                                                                                                                                                                                 |
| `utils/legacy.py`   | Import of a former peer database's verified host ledger and the legacy export.                                                                                                                                                                                                                                                         |
| `utils/legal.py`    | The data-flow matrix behind the privacy policy and the role-dependent check of the operator data.                                                                                                                                                                                                                                      |
| `api/`, `app/`      | `/api/health`, `/api/v1/status` on every node; the network API, dashboard, `/imprint` and `/privacy` on masters only.                                                                                                                                                                                                                  |

---

## Why

Trust in an application should not depend on its operator. A network of independently operated
masters and peers checks what every application publishes — its signed history, the files it serves,
the key changes of its users — and every client recomputes the verdict from the signed raw evidence
with an assignment of signers to operators it chooses itself.

## For developers and agents

- [Node application contract](.agents/CONTRACT.md) — roles, HTTP surfaces and live queries
- [.agents/SKILL.md](.agents/SKILL.md) — what a coding agent needs to work on this app
- The `wf-peering` extension: `PROTOCOL.md` (wire protocol), `CONTRACT.md` (settings, building blocks)

---

## Minimal configurations

All values are Python class attributes in `fluid/_my_config.py` (gitignored); `None` means Python `None`.
These keys are not read from `.ini` files. `JOIN_MASTER` defaults to `"https://peers.webfluid.dev"`, so
`IS_MASTER = True` alone makes a secondary of that network and only an explicit `JOIN_MASTER = None`
founds a network. A default peer with `JOIN_MASTER = None`, `""` or an invalid origin refuses to start
with a message naming the key.

**Primary master**

```python
class MyConfig:
    IS_MASTER = True
    JOIN_MASTER = None
    PEERING_PUBLIC_URL = "https://peers.example.org"
    NETWORK_NAME = "example"
    LEGAL = { ... }                      # see "Operator information" below
```

After the first start the log names the network id; set `PEERING_NETWORK_ANCHOR = "n1.…"` then, so a
lost database can never found a new network silently.

**Secondary master**

```python
class MyConfig:
    IS_MASTER = True
    JOIN_MASTER = "https://peers.example.org"      # any master of the network
    PEERING_PUBLIC_URL = "https://peers2.example.net"
    PEERING_NETWORK_ANCHOR = "n1.…"                # optional: refuse any other network
    LEGAL = { ... }
```

**Default peer** (with `app_configs/peer.example.ini`: `WF_PROCESSING = 0`)

```python
class MyConfig:
    JOIN_MASTER = "https://peers2.example.net"
```

**Application** (WebFluid app with the `peering` Additive)

```python
class Config:
    PEERING_MASTER_URL = "https://peers2.example.net"
```

The policy of the network — inactivity period (`PEERING_INACTIVE_DAYS`, default 30), maximal age of
attestations and the number of independent operator groups for *witnessed* — is set only on the
primary and replicated as signed objects; the same keys on a secondary have no effect.
`PEERING_OPERATORS` (`{group: [node ids or keys]}`) is the operator assignment this master uses for
the verdicts it displays; it is labelled as this operator's view.

`PEERING_TRUSTED_REFERENCES` (`{artifact id: manifest URL}`, at most 32) names the trusted reference
manifests of the **whole network** and is read **only on the primary**. The primary signs it into
the network policy (`wf-net-policy-v2`, next `seq`) at start whenever it changed; secondaries and
default peers receive that signed set over the live link and synchronisation and relay it unchanged.
On a secondary or default peer the setting has no effect at all — not with an empty primary set,
not while the upstream is unreachable — and `/api/v1/status` reports it as `local.effect: "ignored"`.
Only the primary's set makes an observation `verified`; a manifest the application names itself
stays `unreferenced`, and an empty set means no trusted references. Each URL must address a full
commit id (40 or 64 hex characters as a path segment), for example the peering verifier of a
published release:

```python
class Config:
    PEERING_TRUSTED_REFERENCES = {
        "peering_verifier": "https://raw.githubusercontent.com/GrowVolution/WF_peering/<commit>/integrity/manifest.json"
    }
```

A branch or tag can move, so outside debug mode the primary refuses to sign a set containing such a
URL (status `local.effect: "refused"`, reason `REFERENCE_NOT_PINNED`; the set in force stays), and
every observer refuses to fetch one (`REFERENCE_NOT_PINNED`, `unreferenced`); debug mode accepts it
for development. Allowed hosts are `PEERING_REFERENCE_HOSTS` (default `raw.githubusercontent.com`)
on every observing node.

Every artifact observation is signed as `wf-net-attest-v2` naming the policy whose set it used, so
earlier observations keep their provenance after the primary changes the set. A node restarted with
its database reuses only the set it verified before; with an empty database it has no references
until the primary's signed set arrives. `/api/v1/status` → `references` shows `origin` (`primary`
or `none`), `seq`, `policy` (object id), `signer`, `signed_at`, `references`, `count`, `via`
(`self`, `live` or `sync` and the node it came from) and `local` (`configured`, `effect`: `source`,
`refused`, `ignored` or `none`, `reason`).

Below the reference set the dashboard says whom to ask for a further reference, with contact channels
only (e-mail, phone, contact form; the imprint keeps the rest). The primary shows its own `LEGAL`
channels. A secondary names the operator of the primary master from the primary's latest verified
operator declaration (`wf-net-operator-v1`) and shows the channels of the imprint the primary serves at
`/api/v1/net/operator` only after its digest matched the `imprint` digest of that declaration. It keeps
the last verified channels while the declaration they match is in force, also while the primary is
unreachable, and says when they were checked. When the declaration changes and the new imprint cannot
be fetched, when it does not match, or when no valid declaration is known, it shows no channels, says
that they cannot be confirmed and links the primary's `/imprint`. Every secondary checks this on its
own, so a secondary behind another secondary trusts nothing its upstream says about the primary.
Verified channels are held in memory: after a restart without a reachable primary there are none until
the next successful check (hourly job `contact`, or a dashboard view at most every 5 minutes).

---

## Running a node

Requirements: WebFluid `1.0.0rc1` and the `wf-peering` extension from its checkout:

```bash
pip install -e ../wf-site/extensions/peering
wf migrate init main && wf migrate revision main -a && wf migrate upgrade main
wf run main -p 8001
```

Masters use `app_configs/master.example.ini`, default peers `app_configs/peer.example.ini`. The node
key is created in `keys/node.key` (mode `0600`); a primary also writes `keys/genesis.json` next to it.
Keep both in your backups: a primary that loses its database restores the binding from
`genesis.json`; one that loses its key cannot sign as primary again — the network stays with the old
id and the secondaries keep it.

**Master outage.** Secondaries keep the network, admit members and accept events, which stay
*submitted* until the primary is back and orders them. A secondary never founds a network; an
unreachable upstream is retried.

**Changing the entry master** inside the same network keeps identity and history. Another network
needs an explicit rebinding (`PEERING_NETWORK_ANCHOR` set to the new id).

### Live link and distribution

Every master offers the live link on its WebFluid event socket `/ws/events` and therefore needs
`EXT_EVENTS = 1` (`app_configs/master.example.ini`); a master without it refuses to start
(`EVENTS_REQUIRED`). Secondaries and default peers connect outbound to their master with one
long-lived `httpx2` client (`wss://` behind TLS), so a default peer behind NAT or a private address
takes part fully; it needs neither `EXT_EVENTS` nor an open port.

| Role         | On the live link                                                                                             |
|--------------|--------------------------------------------------------------------------------------------------------------|
| Primary      | Offers `/ws/events`, signs the heartbeat (ticks every `PEERING_NET_INTERVAL` s) and keeps the network clock. |
| Secondary    | Connects to its master, offers `/ws/events` to its own members and relays in both directions.                |
| Default peer | Connects to its master, acknowledges ticks, verifies block jobs, follows verified redirects.                 |

The primary is the only authoritative clock: when only the path to it breaks, everyone below keeps
the last judgement and reports `primary-lost` instead of starting a clock of its own. A member that does not acknowledge
the heartbeat for longer than `PEERING_INACTIVE_HOURS` (default `1`) leaves the active set — the
statistics, the measured chain height, block work and assignment — and returns with its next
acknowledgement. Its signed history stays verifiable.

Masters sample CPU and memory every `PEERING_LOAD_INTERVAL` seconds (default `5`) against the real
process or container limits; above `PEERING_CPU_CRITICAL` or `PEERING_RAM_CRITICAL` (both `90` %) a
master announces once that it takes no new members or work, and announces its recovery once.
Secondaries — and the primary once a secondary is alive — move applications and default peers to a
nearer master first, to a less busy one among about equally far masters (within
`PEERING_SPREAD_TOLERANCE_KM`, default `300`), never to an overloaded one. The move is a signed
redirect that holds for the member's runtime only. Positions come from `PEERING_LOCATION` or a lookup
at start (`PEERING_LOCATION_IPV4_URL`, `PEERING_LOCATION_GEO_URL`; `None` turns it off) and stay
coarse and in memory.

**Fallback primary.** The primary announces in its signed policy (`wf-net-policy-v3`) how long its
secondaries wait before they replace it: `PEERING_FALLBACK_AFTER` (default `150` s, never less than
four tick intervals), `PEERING_FALLBACK_COLLECT` (`60` s for collecting the election statements) and
`PEERING_FALLBACK_SEAL` (`600` s for sealing the outage records after its return). Only the primary
reads these keys. Every secondary keeps the announced configuration, the roster of secondaries and the
last heartbeat in its state (`peering_state` → `fallback`) and restores them after a restart. A
secondary that sees no heartbeat for three intervals asks the primary directly (`GET /api/v1/net/clock`);
outside an outage that heartbeat only keeps the detection current — it is neither forwarded nor
acknowledged — so a live link that is still reconnecting after the primary's return opens no new
outage. When no heartbeat arrives for `after` seconds, every secondary posts a signed statement of its attached peers
and applications, free CPU and memory and uptime to every other secondary (`POST /api/v1/net/fallback`)
and, once all statements are exchanged, every one of them elects the same winner; a strict majority
excludes unreachable secondaries after `collect` seconds, a minority never elects. The winner signs
fallback heartbeats and keeps the clock, liveness, assignment and redirects running under the last
policy; it cannot sign a policy, references, revocations or blocks, so chain events wait for the
primary. Secondaries reject a fallback that deviates or falls silent and elect the next one; the first
primary heartbeat ends the fallback, and the primary seals every statement, claim and incident into
its event chain (`wf-net-block-v2`). `PEERING_FALLBACK_CANDIDATE = False` keeps a secondary from
standing for election (it still votes and checks). The dashboard's *Resilience* card and
`GET /api/v1/status` (`live.fallback`, `resilience`) show the configuration, the master's own state,
the outages, the fallback and its operator, deviations, secondaries at the outage and whether the
records are sealed.

The primary hands the checking of block candidates to alive default peers in turns and does it
itself, or through an available secondary, when none is alive. It still orders, checks and signs
every block alone; a block height is sealed once, so a late, repeated or reassigned answer never adds
an event twice.

**Scheduler jobs.** The live link replaced the former polling loop, the `blocks` job (the primary's
block loop and the witnesses now react to the live link) and the one-off `policy` job (the startup
already maintains the policy). What remains:

| Job                        | Runs on    | Why it is still needed                                                                                                                          |
|----------------------------|------------|-------------------------------------------------------------------------------------------------------------------------------------------------|
| `replicate`                | every node | Re-observes served files and renews attestations before `attest_max_age`, even without new heads.                                               |
| `operator`                 | masters    | Renews the signed operator declaration at least every 7 days.                                                                                   |
| `contact`                  | secondary  | Re-checks the primary operator's contact channels against its signed declaration every hour.                                                    |
| — (`FallbackService`)      | secondary  | Not a scheduler job: a live service checks every 2 s for a lost primary, a pending election or a silent fallback and drives the fallback clock. |
| `startup` (`wf-peering`)   | every node | Boots identity, legacy import, location, founding and starts the live services.                                                                 |
| `heartbeat` (`wf-peering`) | every node | Records uptime every 60 s and restarts a live service whose task ended (watchdog).                                                              |
| `activity` (`wf-peering`)  | every node | Journals the hourly request counters.                                                                                                           |
| `retention` (`wf-peering`) | every node | Prunes nonces, purges long-inactive application replicas and old declarations daily.                                                            |

### With Docker

`docker-compose.yaml` holds two example services: `master` behind Traefik with a public router, and
`peer` without any Traefik label, published port or public URL. The `Dockerfile` installs `wf-peering`
from PyPI; until the extension version in this working tree is released, install it from the checkout
instead (mount it and `pip install -e`).

### Local multi-node demo

The integration test starts a complete network in separate processes with their own keys and
databases — a primary, a secondary, a secondary that joins through the secondary, a default peer on an
unknown port and two applications with the real `peering` Additive:

```bash
cd tests
PEERING_E2E=1 python -m pytest -q integration/test_network_e2e.py
```

`PEERING_E2E_KEEP=1` keeps the folders (logs in `node.log`) under the temp directory. The test checks
formation and convergence, the inventory of a default peer (`/api/health`, `/api/v1/status` only), a
verdict recomputed from raw evidence in Python and in the browser verifier, the separation of two
applications, a receipt witnessed by two masters, a primary outage without re-founding and an
unreachable upstream that never founds.

`integration/test_live_e2e.py` runs the live link: a primary behind TLS (local CA), a secondary A over
`wss://`, a secondary B behind A, a default peer behind B and an application. It checks ticks down and
acknowledgements up through three hops, the redirect of the application to the nearest master, block
work on the default peer, forged and anonymous socket traffic, recovery of a missed block with the
inactivity expiry and return, and the loss of the path to the primary without a second clock. Ports
come from `8100-8199` (`PEERING_E2E_PORTS`), data folders from `PEERING_E2E_BASE` (default: temp).

---

## Checking an application yourself

1. Obtain a master URL and the network id from a source you trust, not from the application.
2. Fetch `GET <master>/api/v1/apps/<app id>/evidence`. It contains only signed objects: genesis,
   policies, admissions, the application's heads, attestations, sightings and consistency proofs.
3. Evaluate it with your anchor and your operator assignment — in Python
   `wf_peering.protocol.evidence.evaluate(bundle, anchor, operators)`, in a native client the users SDK's
   `NetworkEvidence.verifyApp`, in a browser outside the application `verifier.evaluate`. All three
   reproduce the shared vectors of `wf-peering`.

The master's dashboard (`/`, `/apps/<id>`) shows the same verdict computed by that master with its
operator's assignment, plus the raw evidence link.

---

## Operator information

Masters render `/imprint`, `/privacy` and the machine-readable operator statement
`GET /api/v1/net/operator` from `LEGAL`; default peers serve none of them. Without complete information
a master refuses to start outside debug mode (`LEGAL: incomplete …` names every missing field); in
debug mode the pages show what is missing. Conditional fields are only required when their condition
applies (the validation names them).

```python
LEGAL = {                                                  # example values — replace every one
    "operator": {
        "name": "Beispiel Peering e.V.", "form": "association",   # natural_person, sole_trader, company, association, public_body
        "country": "DE",                                   # ISO 3166-1 alpha-2 of the establishment
        "commercial": False,                               # True: geschäftsmäßig, in der Regel gegen Entgelt → § 5 DDG
        "registered": True,                                # companies always; then "register" is required
        "register": { "court": "Amtsgericht Musterstadt", "type": "VR", "number": "VR 12345" },
        "representatives": ["Erika Beispiel (Vorsitz)"],   # required for company, association, public_body
        "address": ["Musterweg 1", "12345 Musterstadt", "Deutschland"],
        "email": "kontakt@example.org", "contact_form": "https://example.org/kontakt",
        # optional: "legal_form" (required for companies), "phone", "vat_id", "economic_id", "capital",
        # "outstanding", "permit_required" + "supervisory_authority", "profession", "in_liquidation",
        # "journalistic" + "editorial" {"name", "address"} (§ 18 Abs. 2 MStV)
    },
    "privacy": {
        "legal_basis": "art6_1_f",                         # the operator confirms the documented assessment
        "controller_email": "datenschutz@example.org",
        "hosting": "Example Hosting GmbH, data centre in Germany, processing on our behalf (Art. 28 GDPR)",
        "proxy_logs_days": 7, "backups_days": 14,          # 0 / None when not kept
        "supervisory_authority": "…",
        "transfers": False,                                # False = the operator transfers nothing itself; or a text with the safeguards
        "dpo": False,                                      # False = none appointed; or {"name", "email"}
        # outside the EU/EEA: "representative": {"name", "address"} or "representative_exempt": True (Art. 27(2) GDPR)
        # optional: "controller": {...}, "joint": "...", "updated": "..."
    }
}
```

The imprint names the provisions it follows (`§ 5 DDG` only for `commercial` operators, `§ 18 Abs. 1
MStV` always, `§ 18 Abs. 2 MStV` with an editorial). `/api/v1/net/operator` returns the public imprint
fields (`fields.imprint`: name, form, legal form, address, country, contact data, representatives,
register, VAT/economic id, capital, supervisory authority, profession, liquidation, editorial,
provisions — never the `privacy` section or deployment values), their SHA-256 and the master's signed
operator declaration. Only the declaration is replicated to the network: name, form, country and the
register entry, VAT and economic identification number (`fields.replicated`), plus the imprint digest.
Clients use it to count distinguishable operators without a manual list; a master that copies another
organisation's register number only merges into that organisation's group. Publish every identifier
you have — a master that names only its VAT number and one that names only the register entry of the
same company count as two operators.

The operator must confirm the facts the texts rest on: who runs the node and in which legal form,
whether `§ 5 DDG` applies (geschäftsmäßige digitale Dienste) or only `§ 18 MStV`, the hosting set-up
and whether the reverse proxy logs, backup periods, the competent supervisory authority, known
third-country transfers and whether arrangements with other operators exist. The privacy policy
follows the data-flow matrix in `fluid/utils/legal.py`; the site sets no cookies and uses no local
storage.

---

## Former peer databases

A peer of the former host–peer topology kept a verified copy of one host's ledger. At startup the app
imports it once, after verifying every entry against the pinned host key, as the replica of the
application `app1.<hash of that key>` (`peering_state` → `legacy_migration`). A failed verification
imports nothing; the legacy tables stay untouched. `LegacyMigration.export(path)` writes the rest
(sync runs, observations, legacy checkpoints, conflicts) as readable JSON.

---

## Tests

```bash
cd tests
python -m pytest -q
```

In-process tests of a primary (topology resolution, founding, join rules, replay and audience checks,
inactivity at the exact boundary, policy, chain, evidence, search, dashboard and legal pages, legacy
import) and of the live link (`test_net_live.py`: the public socket inventory, hello and relay
checks, the HTTP entry point, inactivity expiry and return, clock gaps, load announcements, redirects,
delegated block work with late, foreign, wrong and missing results). The multi-process tests run with
`PEERING_E2E=1` (see above).

---

## License

The WebFluid Peer application is maintained by **GrowVolution e.V.** and released under the
[GNU General Public License v3.0](LICENSE).
