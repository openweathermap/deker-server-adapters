from dataclasses import dataclass, field
from functools import cached_property
from logging import getLogger

from cantok import DefaultToken
from deker.ctx import CTX
from deker.uri import Uri
from deker_tools.hash_ring import HashRing
from deker_tools.typings import Sentinel
from httpx import Response

from deker_server_adapters.consts import (
    LAST_MODIFIED_HEADER,
    SERVER_TIMEOUTS,
    STATUS_OK,
    TIMEOUT_LIMITS,
    TIMEOUTS_KEY,
)
from deker_server_adapters.errors import DekerClusterError, DekerServerError, server_body
from deker_server_adapters.utils.requests import make_request
from deker_server_adapters.utils.version import get_api_version

logger = getLogger(__name__)

CLUSTER_MODE = "cluster"


@dataclass
class Node:
    """Node of cluster: its address, its id and the storage it serves."""

    host: str
    port: str
    protocol: str = "http"
    id: str | None = None
    storage: str | None = None

    @cached_property
    def url(self) -> Uri:
        """Get the uri of the node: ``protocol://host:port``."""
        return Uri.create(f"{self.protocol}://{self.host}:{self.port}")

    def __hash__(self) -> int:
        """Use string form of the node as a Hash."""
        return hash(str(self))

    def __str__(self) -> str:
        """Get the id of the node, the key it is placed on the hash ring by; empty without an id."""
        return self.id or ""


def _nodes_from_dicts(nodes: list[dict]) -> list[Node]:
    """Build the nodes from their dictionaries, sorted by their ids.

    :param nodes: node dictionaries from the server
    :returns: the nodes
    """
    return sorted((Node(**node_dict) for node_dict in nodes), key=str)


@dataclass
class ClusterConfig:
    """Config of the cluster as the server reports it.

    :param mode: mode of the server, ``cluster`` for a cluster
    :param leader: the leader node, which takes the writes of the collections and the VArrays
    :param current: the nodes serving the data now
    :param target: the nodes the data is being moved to, only while the cluster is rebalancing
    :param cluster_status: status reported by the server
    :param raft: the nodes of the RAFT, sorted by their ids; the client asks them for the config when the leader is lost
    """

    mode: str
    leader: Node
    current: list[Node]
    target: list[Node] | None = None  # Only appears when cluster in rebalancing mode
    cluster_status: str | None = ""
    raft: list[Node] = field(default_factory=list)
    __hash_ring: HashRing[Node] = field(init=False)
    __hash_ring_target: HashRing[Node] = field(init=False)

    @classmethod
    def from_dict(cls, cluster_config_dict: dict) -> "ClusterConfig":
        """Create cluster config from dict.

        :param cluster_config_dict: Cluster configuration that comes from server.
        :returns: ClusterConfig instance
        :raises DekerClusterError: if the leader is not among the raft nodes
        """
        leader_id = cluster_config_dict["leader_id"]

        # cluster always returns all current RAFT nodes, thus we don't need to check target config to know the leader;
        # the RAFT nodes are kept to look for the leader when it is lost
        raft_nodes = _nodes_from_dicts(cluster_config_dict["raft"])
        leader = next((node for node in raft_nodes if node.id == leader_id), None)

        if not leader:
            raise DekerClusterError(message="No leader has been found")

        current = _nodes_from_dicts(cluster_config_dict["current"])
        target = _nodes_from_dicts(cluster_config_dict["target"]) if "target" in cluster_config_dict else None

        return cls(
            mode=cluster_config_dict["mode"],
            leader=leader,
            current=current,
            target=target,
            cluster_status=cluster_config_dict.get("cluster_status"),
            raft=raft_nodes,
        )


def is_config_in_cluster_mode(config: dict | None, ctx: CTX) -> bool:
    """Check if mode from config is set to cluster.

    :param config: Config from response
    :param ctx: Context of app
    :returns: ``True`` if the server runs in cluster mode
    :raises DekerClusterError: if the uri lists several servers and the config is not a cluster one
    """
    if not ctx.uri.servers:
        return config is not None and config.get("mode") == CLUSTER_MODE

    if config is None or config.get("mode") != CLUSTER_MODE:
        raise DekerClusterError(
            Sentinel if config is None else config,
            "Server responded with wrong config. Key 'mode' either doesn't exist or its value differs from 'cluster'",
        )

    return True


def apply_config(config_dict: dict, ctx: CTX) -> None:
    """Apply config from server.

    The config, the leader as the base url of the client and the hash rings go into the context.

    :param config_dict: Config from server
    :param ctx: Application context
    :raises DekerClusterError: if the leader is not among the raft nodes
    """
    config = ClusterConfig.from_dict(config_dict)
    # Config
    ctx.extra["cluster_config"] = config

    # Httpx Client
    ctx.extra["httpx_client"].base_url = config.leader.url.raw_url
    ctx.extra["httpx_client"].cluster_mode = True

    # Hash Ring
    ctx.extra["hash_ring"] = HashRing(config.current)

    ctx.extra["hash_ring_target"] = None  # To avoid check within the dict
    if config.target:
        ctx.extra["hash_ring_target"] = HashRing(config.target)


def apply_config_of(response: Response, ctx: CTX) -> None:
    """Apply the cluster config the body of a response of the server carries: the ping, a 412 or a 421.

    Nothing is applied when the body is not a complete cluster config: the config of the client stays.

    :param response: the response with the config
    :param ctx: Application context
    :raises DekerClusterError: if the body is not a complete cluster config, or the leader is not among the raft nodes
    """
    try:
        apply_config(server_body(response), ctx)
    except (KeyError, TypeError):  # a key of the config or of a node is missing, a value is of another kind
        raise DekerClusterError(
            response, "Server responded with wrong config. It is not a complete cluster config"
        ) from None


def apply_timeouts(config_dict: dict, ctx: CTX) -> None:
    """Make the timeouts the server reported at the ping the settings of the client.

    The defaults of the server become ``read_timeout`` and ``write_lock_timeout`` of the client: an operation
    without its own timeout waits as long as the server does. The limits of the server are kept in the context
    extra under ``timeout_limits``, for the logs. An older server reports no timeouts: the settings stay.

    :param config_dict: JSON of the ping
    :param ctx: Application context
    :raises DekerServerError: if the timeouts are not four positive integer numbers of seconds
    """
    if TIMEOUTS_KEY not in config_dict:
        return
    timeouts = config_dict[TIMEOUTS_KEY]
    if not isinstance(timeouts, dict) or not all(
        type(timeouts.get(name)) is int and timeouts[name] > 0 for name in SERVER_TIMEOUTS
    ):
        raise DekerServerError(message=f"The server reported invalid timeouts: {timeouts}")
    ctx.config.read_timeout = timeouts["read_timeout"]
    ctx.config.write_lock_timeout = timeouts["write_lock_timeout"]
    ctx.extra[TIMEOUT_LIMITS] = {
        "max_read_timeout": timeouts["max_read_timeout"],
        "max_write_lock_timeout": timeouts["max_write_lock_timeout"],
    }
    logger.info(
        "Timeouts of the server: read %s s, write lock %s s; the limits: read %s s, write lock %s s",
        timeouts["read_timeout"],
        timeouts["write_lock_timeout"],
        timeouts["max_read_timeout"],
        timeouts["max_write_lock_timeout"],
    )


def request_and_apply_config(ctx: CTX) -> None:
    """Ping the server (every server of a cluster uri), check it answers and apply the config it returns.

    The timeouts of the server become the settings of the client, the cluster config is applied in a cluster.

    :param ctx: Application context
    :raises DekerServerError: if no server answered the ping, or the answer was not 200; the error names every server
        that did not answer with the reason; the http client is closed then. Also if the server reported invalid
        timeouts
    :raises DekerClusterError: if the config of a cluster uri is not a cluster config, or the config is not a json;
        if the server says it is a cluster and its answer has no ``last-modified`` header or no complete cluster config
    """
    httpx_client = ctx.extra["httpx_client"]
    url = f"{get_api_version()}/ping"

    # If we do healthcheck in cluster
    nodes = [*ctx.uri.servers] if ctx.uri.servers else [ctx.uri.raw_url]
    failures: list[str] = []
    response = make_request(url=url, nodes=nodes, client=httpx_client, failures=failures, token=DefaultToken())

    if response is None:
        httpx_client.close()
        raise DekerServerError(message=f"No DEKER server answered the healthcheck: {'; '.join(failures)}")
    if response.status_code != STATUS_OK:
        httpx_client.close()
        raise DekerServerError(
            response, f"The DEKER server at {response.url} answered the healthcheck with status {response.status_code}."
        )

    try:
        body = response.json()
    except ValueError:  # not JSON or not UTF-8: JSONDecodeError and UnicodeDecodeError are both ValueError
        if ctx.uri.servers:
            raise DekerClusterError(response, "Server responded with wrong config. Couldn't parse json") from None
        return
    config = body if isinstance(body, dict) else None  # JSON that is not an object is no config
    if config is not None:
        apply_timeouts(config, ctx)
    if not is_config_in_cluster_mode(config, ctx):
        return
    if LAST_MODIFIED_HEADER not in response.headers:
        raise DekerClusterError(response, f"No {LAST_MODIFIED_HEADER} header found in response.")
    # Set hash of config
    httpx_client.headers.update({LAST_MODIFIED_HEADER: response.headers[LAST_MODIFIED_HEADER]})
    apply_config_of(response, ctx)
