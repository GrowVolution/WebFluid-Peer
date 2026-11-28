# Changelog

## Unreleased

- Node and application test hosts load `fluid.prepare_fluid()` through the same entry point used by migrations and deployments, including the multi-process network fixtures.

## Trusted references from the primary — 27 November 2026

Follows `wf-peering` 1.0a1 § Trusted references.

- **The primary dictates the reference set.** Only the primary reads `PEERING_TRUSTED_REFERENCES`; it
  signs the set into the network policy (`wf-net-policy-v2`) at start when it changed, and refuses an
  invalid or (outside debug mode) unpinned set, keeping the set in force. Secondaries and default
  peers use only the set of the verified policy in force and relay it byte for byte; their own
  setting is ignored (startup warning, journal `peering:references-ignored`).
- **Observations carry their provenance.** Artifact attestations are signed as `wf-net-attest-v2`
  with the policy id of the set used (`null` without a set); a removed or replaced reference stops
  counting, earlier attestations keep naming the set they were made under.
- **Policies travel on after a reconnect.** A relay now also pushes policy objects it learned through
  synchronisation (not only those signed or received live), so a set the primary signs while a
  secondary is reconnecting reaches the nodes below it at once instead of at the next anti-entropy
  run (`PEERING_SYNC_INTERVAL`).
- **Status.** `/api/v1/status` → `references` (`origin`, `seq`, `policy`, `signer`, `signed_at`,
  `references`, `count`, `via`, `local`); the dashboard shows the set, its version, the relaying node
  and whether a local setting is ignored or was refused. The legal context no longer reports a
  `references` flag from the local setting.
- **Whom to ask for a further reference.** The dashboard shows a contact hint below the reference set:
  the primary asks to contact its own operator (`LEGAL` e-mail, phone, contact form); a secondary names
  the operator of the primary master from its verified operator declaration and shows the primary's
  contact channels only when the imprint served at `/api/v1/net/operator` matches the declaration's
  imprint digest. It keeps the last verified channels while that declaration is in force, also during a
  disconnection, and otherwise shows none and links the primary's imprint. New hourly job `contact` on
  secondaries; `ContactService` in `fluid/services/contact.py`. No protocol change.
- **Upgrade.** The first start of an upgraded primary signs a `wf-net-policy-v2` (also with an empty
  set). Secondaries and default peers that carried their own `PEERING_TRUSTED_REFERENCES` lose them:
  their observations are `unreferenced` until the primary signs a set. Run all nodes on the new
  version: older nodes refuse the v2 contexts (`UNKNOWN_TYPE`) and keep the last v1 policy.
- **Tests.** `tests/integration/test_references_e2e.py` (`PEERING_E2E=1`): primary → secondary A →
  secondary B → default peer with contradicting local sets — first set, replacement and removal,
  empty set, a secondary-signed update, reconnect, restart and an emptied database.

## Live link and network distribution — 25 November 2026

Follows `wf-peering` 1.0a1 § Live link.

- **Live link instead of polling.** Masters offer the live link on their WebFluid event socket
  `/ws/events`; secondaries and default peers connect to their master with one long-lived client
  (`PublicEventService`, `wss://` behind TLS) and relay in both directions, so a chain default peer →
  secondary → secondary → primary works and default peers behind NAT take part fully. Only the queries
  `peering:live:hello` and `peering:live:send` are public; every message is verified before it changes
  anything.
- **Heartbeat.** The primary signs ticks every `PEERING_NET_INTERVAL` seconds and is the only clock;
  every member acknowledges them. Masters know which members are alive, down or unreachable, which
  master each one uses, the load, coarse location, connection counts and chain height of every master,
  and whether the path to the primary is lost.
- **Active set.** A member that does not acknowledge for longer than `PEERING_INACTIVE_HOURS` (1)
  leaves statistics, the measured chain height, block work and assignment, and returns with its next
  acknowledgement. `GET /api/v1/status` shows `active` members per role and `chain.network_height`.
- **Load.** Masters measure CPU and memory every `PEERING_LOAD_INTERVAL` seconds (5) against their
  process or container limits and announce once when they cross `PEERING_CPU_CRITICAL` or
  `PEERING_RAM_CRITICAL` (90 %), and once when they recover.
- **Assignment.** Masters determine their coarse location at start and move applications and default
  peers by signed redirects: distance first, occupancy among about equally far masters
  (`PEERING_SPREAD_TOLERANCE_KM`), never to an overloaded master. A redirect holds for the member's
  runtime only.
- **Block work.** The primary hands the checking of block candidates to alive default peers, or to
  masters when none is alive, and seals every height once itself.
- **Jobs.** The `blocks` and `policy` jobs and the former polling loop of `utils/link.py` are gone;
  `replicate` no longer submits attestations (the live link pushes them). `replicate` and `operator`
  remain; the README names why.
- **Privacy policy.** Two new data flows: the live link of members (coarse location, heartbeat
  answers, load; in memory only) and the location lookup of the master.
- **Upgrade:** masters need `EXT_EVENTS = 1` (a master without it refuses to start with
  `EVENTS_REQUIRED`); install `httpx-ws` (`constraints.txt`). New settings with their defaults are in
  `fluid/config.py`; nothing has to be configured. No table changed.
