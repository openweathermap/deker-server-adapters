import re

from unittest.mock import patch

import httpx
import pytest

from cantok import DefaultToken
from deker.arrays import Array
from deker.ctx import CTX
from deker_tools.cancel import TokenCancelledError
from deker_tools.hash_ring import HashRing, get_hash_key
from pytest_httpx import HTTPXMock

from tests.conftest import FIRED_TOKENS, fired_token

from deker_server_adapters.cluster_config import apply_config
from deker_server_adapters.consts import (
    NON_LEADER_WRITE,
    RATE_ERROR_MESSAGE,
    REBALANCING_STATUS,
    TOO_LARGE_ERROR_MESSAGE,
)
from deker_server_adapters.errors import (
    DekerBaseRateLimitError,
    DekerClusterError,
    DekerDataPointsLimitError,
    DekerRateLimitError,
    HashRingError,
)
from deker_server_adapters.models import Status
from deker_server_adapters.utils.requests import get_node_of, make_request, request_in_cluster


def test_moved_array_is_requested_from_the_target_node(
    ctx: CTX, httpx_mock: HTTPXMock, mocked_ping: dict, nodes: list[dict], array: Array
):
    """During rebalancing an array the server reports as moved is read from the node of the target ring."""
    target = {**nodes[0], "id": "8381202B-8C95-487A-B9B5-0B5270568099", "port": 8099}
    apply_config({**mocked_ping, "cluster_status": REBALANCING_STATUS, "target": [target]}, ctx)
    httpx_mock.add_response(url=re.compile(r".*/status$"), text=Status.MOVED.value)
    httpx_mock.add_response(url=re.compile(r".*:8099/.*"), json={"moved": True})

    response = request_in_cluster("v1/anything", array, ctx, should_check_status=True, token=DefaultToken())

    assert response is not None
    assert response.url.port == 8099
    assert response.json() == {"moved": True}
    status_request = httpx_mock.get_request(url=re.compile(r".*/status$"))
    assert status_request is not None
    assert status_request.url.path == f"/v1/collection/{array.collection}/array/by-id/{array.id}/status"


@pytest.mark.parametrize(
    "description",
    [
        pytest.param({"id_": "8381202B-8C95-487A-B9B5-0B5270568099"}, id="by-id"),
        pytest.param({"primary_attributes": {"foo": "bar"}}, id="by-primary-attributes"),
    ],
)
def test_status_of_a_described_array_cannot_be_checked(
    ctx: CTX, httpx_mock: HTTPXMock, mocked_ping: dict, nodes: list[dict], description: dict
):
    """A status check needs the array instance: a dict during rebalancing is refused before any request."""
    apply_config({**mocked_ping, "cluster_status": REBALANCING_STATUS, "target": nodes}, ctx)

    with pytest.raises(TypeError, match="instance"):
        request_in_cluster("v1/anything", description, ctx, should_check_status=True, token=DefaultToken())
    assert not httpx_mock.get_requests()


@pytest.mark.parametrize(("kind", "error"), FIRED_TOKENS)
def test_a_fired_token_sends_nothing_not_even_the_status_check(
    kind: str,
    error: type[TokenCancelledError],
    ctx: CTX,
    httpx_mock: HTTPXMock,
    mocked_ping: dict,
    nodes: list[dict],
    array: Array,
):
    apply_config({**mocked_ping, "cluster_status": REBALANCING_STATUS, "target": nodes}, ctx)
    sent = len(httpx_mock.get_requests())

    with pytest.raises(error):
        request_in_cluster("v1/anything", array, ctx, should_check_status=True, token=fired_token(kind))
    assert httpx_mock.get_requests()[sent:] == []


@pytest.mark.parametrize(
    "description",
    [
        pytest.param({"id_": "8381202B-8C95-487A-B9B5-0B5270568099"}, id="by-id"),
        pytest.param({"primary_attributes": {"foo": "bar"}}, id="by-primary-attributes"),
    ],
)
def test_node_of_an_array_is_the_node_of_its_key(ctx: CTX, description: dict):
    ring = ctx.extra["hash_ring"]
    assert get_node_of(ring, description) == ring.get_node(get_hash_key(description))


@pytest.mark.parametrize(
    ("nodes_of_the_ring", "description", "message"),
    [
        pytest.param(True, {"primary_attributes": {}}, "nothing to hash", id="no-key"),
        pytest.param(False, {"id_": "8381202B-8C95-487A-B9B5-0B5270568099"}, "no nodes", id="empty-ring"),
    ],
)
def test_ring_errors_are_errors_of_the_adapters(ctx: CTX, nodes_of_the_ring: bool, description: dict, message: str):
    """The error of the ring from deker-tools comes out as the Deker error of the adapters, without its chain."""
    ring = ctx.extra["hash_ring"] if nodes_of_the_ring else HashRing([])
    with pytest.raises(HashRingError, match=message) as error:
        get_node_of(ring, description)
    assert error.value.__cause__ is None
    assert error.value.__suppress_context__


def test_request_for_an_array_without_a_key_sends_nothing(ctx: CTX, httpx_mock: HTTPXMock):
    with pytest.raises(HashRingError, match="nothing to hash"):
        request_in_cluster("v1/anything", {"primary_attributes": {}}, ctx, token=DefaultToken())
    assert not httpx_mock.get_requests()


NODES = ["http://one.test", "http://two.test"]
ANY_URL = re.compile(r".*/v1/anything$")


def _ask(path: str, ctx: CTX, array: Array) -> httpx.Response | None:
    """Send the request the way the adapters do: for an array to its node, or for metadata to every node in turn.

    :param path: ``data`` - by the hash ring to the node of the array, ``metadata`` - to the nodes until one answers
    :param ctx: Application context
    :param array: the array of the data request
    :returns: the response, or ``None`` if no node answered
    """
    if path == "data":
        return request_in_cluster("v1/anything", array, ctx, token=DefaultToken())
    return make_request(url="v1/anything", nodes=NODES, client=ctx.extra["httpx_client"], token=DefaultToken())


@pytest.mark.parametrize("path", ["data", "metadata"])
@pytest.mark.parametrize(
    ("status", "body", "error", "message"),
    [
        pytest.param(429, None, DekerRateLimitError, RATE_ERROR_MESSAGE, id="429-rate-limit"),
        pytest.param(
            413,
            {"class": "DatapointsLimitError"},
            DekerDataPointsLimitError,
            TOO_LARGE_ERROR_MESSAGE,
            id="413-too-large",
        ),
    ],
)
def test_a_refusal_by_a_quota_reaches_the_caller_and_asks_no_other_node(
    path: str,
    status: int,
    body: dict | None,
    error: type[DekerBaseRateLimitError],
    message: str,
    ctx: CTX,
    httpx_mock: HTTPXMock,
    rate_limits_headers: dict,
    array: Array,
):
    """The quota belongs to the user, not to the node: the error of the client with the limits of the server comes
    out as it is, instead of the node counted as not answering, and no other node is asked."""
    httpx_mock.add_response(url=ANY_URL, status_code=status, headers=rate_limits_headers, json=body)

    with pytest.raises(error) as raised:
        _ask(path, ctx, array)

    assert type(raised.value) is error
    assert raised.value.message == message
    assert str(raised.value.limit) == rate_limits_headers["RateLimit-Limit"]
    assert str(raised.value.remaining) == rate_limits_headers["RateLimit-Remaining"]
    assert str(raised.value.reset) == rate_limits_headers["RateLimit-Reset"]
    assert len(httpx_mock.get_requests(url=ANY_URL)) == 1


@pytest.mark.parametrize("path", ["data", "metadata"])
def test_a_non_leader_answer_without_a_complete_config_reaches_the_caller_and_asks_no_other_node(
    path: str, ctx: CTX, httpx_mock: HTTPXMock, array: Array
):
    """A 421 without a complete cluster config breaks the protocol: it is DekerClusterError with its reason, not a
    node that did not answer; another node knows no leader either, so it is not asked."""
    httpx_mock.add_response(url=ANY_URL, status_code=NON_LEADER_WRITE, json={"mode": "cluster"})

    with pytest.raises(DekerClusterError, match="not a complete cluster config"):
        _ask(path, ctx, array)

    assert len(httpx_mock.get_requests(url=ANY_URL)) == 1


def test_a_node_that_does_not_answer_is_none_for_the_data(ctx: CTX, httpx_mock: HTTPXMock, array: Array):
    httpx_mock.add_exception(httpx.ConnectTimeout("timed out"), url=ANY_URL)

    assert request_in_cluster("v1/anything", array, ctx, token=DefaultToken()) is None
    assert len(httpx_mock.get_requests(url=ANY_URL)) == 1


def test_a_node_that_does_not_answer_passes_the_metadata_request_to_the_next(ctx: CTX, httpx_mock: HTTPXMock):
    httpx_mock.add_exception(httpx.ConnectTimeout("timed out"), url=re.compile(r"http://one\.test/v1/anything$"))
    httpx_mock.add_response(url=re.compile(r"http://two\.test/v1/anything$"), json={"answered": True})

    with patch("deker_server_adapters.utils.requests.randint", return_value=0):
        response = make_request(url="v1/anything", nodes=NODES, client=ctx.extra["httpx_client"], token=DefaultToken())

    assert response is not None
    assert response.json() == {"answered": True}
    assert [request.url.host for request in httpx_mock.get_requests(url=ANY_URL)] == ["one.test", "two.test"]


# the leader of the cluster of the tests is localhost:8000, the other node of the RAFT localhost:8012
LEADER_ADDRESS = "http://localhost:8000"
GATEWAY_PAGE = b"<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>"
LOST_NODE_ANSWERS = [
    pytest.param({"status_code": 502, "content": GATEWAY_PAGE}, id="502"),
    pytest.param({"status_code": 504, "json": {"code": 504}}, id="504"),
    pytest.param({"exception": httpx.ConnectError("[Errno 111] Connection refused")}, id="refused"),
    pytest.param({"exception": httpx.ReadTimeout("timed out")}, id="read-timeout"),
]


def _add_answer(httpx_mock: HTTPXMock, answer: dict, **matchers: object) -> None:
    """Mock an answer: an exception of httpx when ``answer`` has one, else a response with its arguments."""
    if "exception" in answer:
        httpx_mock.add_exception(answer["exception"], **matchers)
    else:
        httpx_mock.add_response(**answer, **matchers)


@pytest.mark.parametrize("answer", LOST_NODE_ANSWERS)
def test_a_node_on_the_host_of_the_leader_passes_the_metadata_request_to_the_next_and_pings_nothing(
    answer: dict, ctx: CTX, httpx_mock: HTTPXMock, mocked_ping: dict
):
    """The nodes are asked by their addresses, not as the leader: a node that does not answer 200, even on the address
    of the leader, passes the request to the next one as before; no ping for the leader, the config stays."""
    config = ctx.extra["cluster_config"]
    _add_answer(httpx_mock, answer, url=f"{LEADER_ADDRESS}/v1/anything")
    httpx_mock.add_response(url="http://two.test/v1/anything", json={"answered": True})
    httpx_mock.add_response(url=re.compile(r".*/v1/ping$"), json={**mocked_ping, "leader_id": "x"}, is_optional=True)

    with patch("deker_server_adapters.utils.requests.randint", return_value=0):
        response = make_request(
            url="v1/anything",
            nodes=[LEADER_ADDRESS, "http://two.test"],
            client=ctx.extra["httpx_client"],
            token=DefaultToken(),
        )

    assert response is not None
    assert response.json() == {"answered": True}
    assert [request.url.path for request in httpx_mock.get_requests()].count("/v1/ping") == 0
    assert ctx.extra["cluster_config"] is config


@pytest.mark.parametrize("answer", LOST_NODE_ANSWERS)
def test_a_node_of_an_array_on_the_host_of_the_leader_is_answered_as_before_and_pings_nothing(
    answer: dict, ctx: CTX, httpx_mock: HTTPXMock, array: Array
):
    """A request of an Array goes to its node by the hash ring: a 502 or a 504 is its answer, an error of the
    connection is a node that did not answer (None), as before; no ping for the leader, the config stays."""
    config = ctx.extra["cluster_config"]
    _add_answer(httpx_mock, answer, url=ANY_URL)
    pings = [request for request in httpx_mock.get_requests() if request.url.path == "/v1/ping"]

    with patch.object(ctx.extra["hash_ring"], "get_node", return_value=config.leader):
        response = request_in_cluster("v1/anything", array, ctx, token=DefaultToken())

    if "exception" in answer:
        assert response is None
    else:
        assert response.status_code == answer["status_code"]
    # a refused connection of a GET is tried once more over a new connection, as before
    assert {str(request.url) for request in httpx_mock.get_requests(url=ANY_URL)} == {f"{LEADER_ADDRESS}/v1/anything"}
    assert [request for request in httpx_mock.get_requests() if request.url.path == "/v1/ping"] == pings
    assert ctx.extra["cluster_config"] is config
