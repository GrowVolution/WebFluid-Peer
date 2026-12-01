from webfluid import Fluid


def prepare_fluid() -> Fluid:
    _fluid = Fluid(__name__)

    from webfluid.utils import enabled
    if enabled("IN_MIGRATION"): return _fluid

    from webfluid.core.constants import DEBUG
    from .utils.topology import resolve
    topology = resolve(_fluid.config, DEBUG)

    from wf_peering import peering
    from .models import bind
    from .utils.role import NetRole
    config = _fluid.config
    from wf_peering.protocol.network import FALLBACK_LIMITS
    interval = max(2, int(config.get("PEERING_NET_INTERVAL") or 30))
    fallback = {
        "after": max(4 * interval, int(config.get("PEERING_FALLBACK_AFTER") or 150)),
        "collect": int(config.get("PEERING_FALLBACK_COLLECT") or 60),
        "seal": int(config.get("PEERING_FALLBACK_SEAL") or 600)
    }
    fallback = { key: min(max(value, FALLBACK_LIMITS[key][0]), FALLBACK_LIMITS[key][1])
                 for key, value in fallback.items() }
    policy = {
        "inactive_days": int(config.get("PEERING_INACTIVE_DAYS") or 30),
        "attest_max_age": int(config.get("PEERING_ATTEST_MAX_AGE") or 26 * 3600),
        "min_groups": int(config.get("PEERING_MIN_GROUPS") or 2),
        "fallback": fallback
    }
    role = NetRole(topology, config["APP_CONFIG"].get("version"), policy, config.get("NETWORK_NAME") or "webfluid",
                   int(config.get("PEERING_METADATA_RETENTION_DAYS") or 90))
    peering.expand_fluid(_fluid, role=role)
    bind(config.get("PEERING_MODELS_DB_BIND"))

    from wf_peering.settings import settings
    from .utils.apps import AppRegistry
    from .utils.chain import ChainService
    from .utils.network import NetworkService
    from .utils.operator import OperatorService
    from .utils.legal import node_operator
    settings.upstream = topology.upstream
    NetworkService.configure(topology, node_operator(config) if topology.role == "master" else None)
    OperatorService.configure(config, topology)
    AppRegistry.operators = dict(config.get("PEERING_OPERATORS") or {})
    ChainService.operators = AppRegistry.operators

    from .api import setup as setup_api
    _fluid.include_router(setup_api(_fluid, topology))

    from .services import CapacityService, FallbackService, LiveService
    from .utils.store import ObjectStore
    FallbackService.configure(config)
    CapacityService.configure()
    if LiveService.stored not in ObjectStore.listeners: ObjectStore.listeners.append(LiveService.stored)
    _fluid.shutdown_hook(role.stop)

    if topology.role == "master":
        from .exceptions import ConfigurationError
        from .master import setup as setup_frontend
        from .master.hub import EventHubService
        from .utils.legal import validate
        if not enabled("EXT_EVENTS"):
            raise ConfigurationError("EXT_EVENTS", "EVENTS_REQUIRED", "masters offer the live link on /ws/events; "
                                     "set EXT_EVENTS = 1")
        validate(config, DEBUG)
        setup_frontend(_fluid)
        EventHubService.setup()

    if settings.schedule:
        from .jobs import setup as setup_jobs
        setup_jobs(topology)

    return _fluid
