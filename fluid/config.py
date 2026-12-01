from webfluid.core.config import register_config

try: from fluid._my_config import MyConfig
except ImportError:
    class MyConfig: pass

DEFAULT_MASTER = "https://peers.webfluid.dev"


class DefaultConfig:
    APP_CONFIG = {
        "title": "peering",
        "version": "1.0.0",
        "redoc_url": None,
        "docs_url": None,
        "openapi_url": None
    }
    APP_FRONTEND = {
        "type": "none"
    }

    IS_MASTER = False
    JOIN_MASTER = DEFAULT_MASTER
    NETWORK_NAME = "webfluid"

    PEERING_MODELS_DB_BIND = None
    PEERING_PUBLIC_URL = None
    PEERING_NETWORK_ANCHOR = None
    PEERING_OPERATORS = {}
    PEERING_INACTIVE_DAYS = 30
    PEERING_ATTEST_MAX_AGE = 26 * 3600
    PEERING_MIN_GROUPS = 2
    PEERING_METADATA_RETENTION_DAYS = 90
    PEERING_TRUSTED_REFERENCES = {}
    PEERING_FALLBACK_AFTER = 150
    PEERING_FALLBACK_COLLECT = 60
    PEERING_FALLBACK_SEAL = 600
    PEERING_FALLBACK_CANDIDATE = True

    PEERING_INACTIVE_HOURS = 1
    PEERING_LOAD_INTERVAL = 5
    PEERING_CPU_CRITICAL = 90
    PEERING_RAM_CRITICAL = 90
    PEERING_SPREAD_TOLERANCE_KM = 300
    PEERING_REDIRECT_COOLDOWN = 600
    PEERING_WORK_TIMEOUT = 10
    PEERING_SYNC_INTERVAL = 600
    PEERING_RECONNECT_MAX = 60
    PEERING_LOCATION = None
    PEERING_LOCATION_IPV4_URL = "https://api.ipify.org?format=json"
    PEERING_LOCATION_GEO_URL = "https://get.geojs.io/v1/ip/geo/{ip}.json"

    LEGAL = {}

    BABEL_CONFIGURE_SOCKET = False
    BABEL_DEFAULT_LOCALE = "en"
    BABEL_SUPPORTED_LOCALES = [BABEL_DEFAULT_LOCALE, "de"]


@register_config(10)
class Config(MyConfig, DefaultConfig): pass
