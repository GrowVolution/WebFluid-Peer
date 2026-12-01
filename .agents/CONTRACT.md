# WebFluid peer application contract

<!-- index -->
Read this file in parts. Each range is `first-last` as the file stands now — open one with the Read
tool's `offset`/`limit`, or `sed -n 'first,lastp'`.

- `11-27` **Node roles and entry points**
- `28-36` **Live queries and protocol ownership**
<!-- /index -->

## Node roles and entry points

The application factory is `fluid.prepare_fluid`. The launcher in `main.py`, the in-process tests
and the network test harness use this factory. The node role determines which interfaces it exposes.

| Role         | Configuration                                             | Interface                                                                                                                        |
|--------------|-----------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------|
| Primary      | `IS_MASTER = True`, `JOIN_MASTER = None`                  | Founds or restores the network, publishes its reference policy and seals the event chain. Serves the master API and dashboard.   |
| Secondary    | `IS_MASTER = True` with a master origin in `JOIN_MASTER`  | Joins the network, hosts the master API and dashboard, replicates signed objects and witnesses the chain.                        |
| Default peer | `IS_MASTER = False` with a master origin in `JOIN_MASTER` | Connects to a master for replication and attestation. Its HTTP interface consists of `GET /api/health` and `GET /api/v1/status`. |

Masters also serve both status routes, `/imprint` and `/privacy`. The status response includes the
node's topology, network binding and live-link state.

`PEERING_MODELS_DB_BIND` defaults to `None` (the default database). Set it to a name in
`SQLALCHEMY_BINDS` to place the node's network tables and the extension's ledger on one database.

## Live queries and protocol ownership

Masters expose `peering:live:hello` and `peering:live:send`. A verified hello establishes the
member session. Secondaries exchange fallback records over `POST /api/v1/net/fallback` (authenticated,
masters only); `GET /api/v1/net/clock` returns the newest verified tick. Live frames pass signature, membership, role, target and freshness checks before
dispatch. The `wf-peering` extension owns the shared protocols, client and verification rules.

See the [node README](../README.md) for configuration, routes and deployment and the
[agent guide](SKILL.md) for the in-process and multi-process test commands.
