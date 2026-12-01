---
name: app-webfluid-peer
description: Work on the WebFluid peering node app (`peering` repository) — primary and secondary masters and outbound-only default peers of a peering network: genesis, join, signed-object sync, application replication and attestations, the live link, the primary's clock and the elected fallback, the event chain, the dashboard and the legal pages. Load it before changing how a node joins, syncs, attests, sequences, ticks or reports, and before configuring, deploying or testing a node — its task router names the README, contract and `wf-peering` sections a task needs, so the node's source stays closed until you change it.
---

# WebFluid-Peer — agent guide

<!-- index -->
This file is short enough to read whole; the ranges are for coming back to one section. Every file
it points to opens with an index of the same shape — read those first 30 lines, then only the ranges
the task needs.

- `28-46` **Task router**
- `47-95` **Rules**
  - `90-95` Storage
- `96-110` **Verify**
- `111-116` **References**
<!-- /index -->

The node is a plain WebFluid main app without Additives. Everything it shares with applications and
other nodes — protocols, verification, the verdict, the client — comes from the `wf-peering`
extension; this repository adds what only masters and peers do: topology, genesis, join admission,
the signed-object store and sync, replication and attestation, the event chain, the dashboard and the
legal pages. Framework questions go to WebFluid's own skill; protocol questions to the extension's
`PROTOCOL.md` (wire format, normative) and its `.agents/CONTRACT.md` (settings, building blocks),
both found through the extension's `.agents/SKILL.md`.

## Task router

| Task                                               | Rules     | Read                                                                                                     |
|----------------------------------------------------|-----------|----------------------------------------------------------------------------------------------------------|
| Configure a primary, a secondary or a default peer | 2, 4, 6   | [CONTRACT](CONTRACT.md) *Node roles and entry points*; `../README.md` *Minimal configurations*           |
| Run, back up or migrate a node                     | 4, 5, 6   | `../README.md` *Running a node*, *With Docker*, *Former peer databases*                                  |
| Set the network policy or trusted references       | 3         | `../README.md` *Minimal configurations* (policy and `PEERING_TRUSTED_REFERENCES` paragraphs)             |
| Change join, sync, replication or attestation      | 1, 3      | Extension `PROTOCOL.md` *Authenticated requests and join*, *Synchronisation and ordering*                |
| Change a live-link message or session              | 1, 7      | [CONTRACT](CONTRACT.md) *Live queries and protocol ownership*; extension `PROTOCOL.md` *Live link*       |
| Change ticks, liveness or the fallback primary     | 1, 8      | `../README.md` *Live link and distribution* (settings, jobs); extension `PROTOCOL.md` *Fallback primary* |
| Change sequencing, blocks or receipts              | 9         | Extension `PROTOCOL.md` *Event chain and receipts*                                                       |
| Add a periodic task                                | 10        | `../README.md` *Live link and distribution* → **Scheduler jobs** table                                   |
| Change the dashboard, contact hint or legal pages  | 2, 11     | `../README.md` *Operator information* and the contact paragraph of *Minimal configurations*              |
| Add a node table                                   | *Storage* | WebFluid skill → rule 21                                                                                 |
| Test or diagnose a node                            | —         | *Verify* below                                                                                           |

Shared behaviour is changed in the extension first; this repository then adopts the extension's
`CHANGELOG.md` entry in the same release (rule 1).

## Rules

1. **Peer-only behaviour lives in `fluid/`; shared behaviour belongs in `wf-peering`.** If host and
   peer must agree on it, it is extension code and is changed there; every contract change in the
   extension's `CHANGELOG.md` is adopted here in the same release.
2. **The topology decides the surface.** `utils/topology.resolve` turns `IS_MASTER`/`JOIN_MASTER` into
   primary, secondary or peer; master routers, assets, templates and translations are registered only
   for masters (`fluid/app/`), a default peer serves `/api/health` and `/api/v1/status` and nothing else.
   These keys are Python attributes of `MyConfig` in the gitignored `fluid/_my_config.py`, never `.ini`
   entries; `JOIN_MASTER` defaults to `"https://peers.webfluid.dev"`.
3. **Never trust a relay.** Every received object is verified and authorized by `ObjectStore.put`
   (signature, network, signer role, membership chain); masters transport but never author others'
   statements. Only the primary's signed reference set (`wf-net-policy-v2`, from its
   `PEERING_TRUSTED_REFERENCES`) establishes provenance, outside debug mode only at a full commit id;
   any other node's own setting stays without effect, and artifact observations
   (`wf-net-attest-v2`) name the policy they were made under.
4. **Never found by accident.** Only `JOIN_MASTER = None` founds; an existing binding or
   `keys/genesis.json` is restored instead, an anchor without genesis refuses to start, an unreachable
   upstream is retried.
5. **The factory lives in `fluid/__init__.py`** (WebFluid `1.0.0rc1`); `main.py` only starts it.
6. **The node key is a file** (`PEERING_KEY_FILE`); never commit it or put it into config.
7. **The live link has one public surface.** Masters (`EXT_EVENTS = 1`) register exactly the queries
   `peering:live:hello` and `peering:live:send` (`master/hub.py`) and per-member channels after a
   verified hello; every message goes through `LiveService.accept` (signature, network, membership,
   role, target, freshness, dedup, hop limit) before anything changes. Never add a public event or
   query beside them, and never let an unverified frame reach a handler.
8. **The primary is the only authoritative clock.** Only `HeartbeatService.beat` on the primary signs
   ticks; liveness is measured in network time from ticks, local monotonic timers only drive retries,
   timeouts and samples. A node without ticks keeps its judgement instead of inventing time. The one
   exception is an elected fallback (`FallbackService`, driving the extension's `Coordinator`): it signs
   `wf-net-fallback-tick-v1` under the persisted policy and never anything primary-only; keep election,
   deviation and rejection logic in `wf_peering.protocol.election`, not here.
9. **The primary keeps sequencing.** Delegated block work only checks events; the primary accepts a
   result after its own checks (`BlockWorkService.check`) and alone seals a height
   (`ChainService.seal`).
10. **No scheduler job for what the live link does.** Ticks, the block loop, witnessing, relaying and
    the catch-up run in the services in `fluid/services/`; a new periodic task needs a reason the
    live link cannot cover, written next to the job in the README.
11. **Another operator's contact data needs its signature.** The dashboard's reference hint shows the
    primary operator's channels only from an imprint whose digest matches the primary's verified
    `wf-net-operator-v1` declaration (`ContactService`); never take contact data from a relay, the node
    statement or an unverified field, and show none rather than unconfirmed ones.

### Storage

The host model module registers all node tables for both `prepare_fluid()` and migration discovery
under `if not EXECUTION`. Keep network objects, replication cursors and their derived views with the
extension ledger on `PEERING_MODELS_DB_BIND`.

## Verify

- Both the in-process and network harnesses import `prepare_fluid` from `fluid`. Test application
  factories live in `fluid/__init__.py`.
- `python -m pytest -q -p no:cacheprovider` in `tests/` boots the peer in-process (`test_net_live.py`
  covers the live link, liveness, load, assignment and block work).
- `PEERING_E2E=1 python -m pytest -q integration/test_network_e2e.py` in `tests/` runs a real
  multi-process network (masters, peer, two applications with the Additive);
  `integration/test_live_e2e.py` runs the live link over three hops with TLS, recovery, inactivity and
  path loss (ports 8100–8199); `integration/test_fallback_e2e.py` loses the primary, elects, rejects a
  silent fallback, re-elects and seals the records after the return (about 2 min).
- `GET /api/v1/status` of a node shows its topology, network id, anchor, policy, members and sync
  sources, `resilience`, and under `live` the link, the path to the primary, sessions, liveness, load,
  work, redirects and `fallback`.

## References

- [Node application contract](CONTRACT.md) — roles, entry points and protocol ownership
- `../README.md` — running a peer, what it publishes, tests
- The `wf-peering` extension's `.agents/SKILL.md` and `.agents/CONTRACT.md` — settings, protocols,
  public API, trust score; its `PROTOCOL.md` — the normative wire protocol
