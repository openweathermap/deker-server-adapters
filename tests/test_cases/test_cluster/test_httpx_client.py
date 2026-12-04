import logging
import re

import httpx
import pytest

from cantok import AbstractToken, DefaultToken, SimpleToken
from deker import Array, VArray
from deker.ctx import CTX
from deker.errors import DekerBaseApplicationError
from deker_tools.cancel import TokenCancelledError
from deker_tools.typings import Sentinel
from pytest_httpx import HTTPXMock

from tests.conftest import FIRED_TOKENS, fired_token

from deker_server_adapters import retry_after
from deker_server_adapters.array_adapter import ServerArrayAdapter
from deker_server_adapters.cluster_config import apply_config
from deker_server_adapters.consts import (
    LAST_MODIFIED_HEADER,
    LEADER_LOST_RETRY_AFTER,
    LEADER_PING_TIMEOUT,
    NON_LEADER_WRITE,
)
from deker_server_adapters.errors import DekerClusterError
from deker_server_adapters.httpx_client import HttpxClient
from deker_server_adapters.models import Status
from deker_server_adapters.varray_adapter import ServerVarrayAdapter


def test_new_cluster_config_is_applied_after_non_leader_error(
    ctx: CTX, httpx_mock: HTTPXMock, mocked_ping, server_varray_adapter: ServerVarrayAdapter, varray: VArray
):
    new_cluster_config = {
        **mocked_ping,
        "leader_id": "8381202B-8C95-487A-B9B5-0B527056804A",
        "current": [
            {
                "id": "8381202B-8C95-487A-B9B5-0B527056804A",
                "host": "newhost.owm.io",
                "port": 80,
                "protocol": "http",
                "storage": "file:///tmp/deker_server",
            }
        ],
        "raft": [
            {
                "id": "8381202B-8C95-487A-B9B5-0B527056804A",
                "host": "newhost.owm.io",
                "port": 80,
                "protocol": "http",
                "storage": "file:///tmp/deker_server",
            }
        ],
    }
    # Error
    httpx_mock.add_response(
        status_code=NON_LEADER_WRITE,
        method="PUT",
        json=new_cluster_config,
        url=re.compile(f"{ctx.extra['cluster_config'].leader.url.raw_url}"),
    )
    # Ok, on the new leader only
    httpx_mock.add_response(status_code=200, method="PUT", json={}, url=re.compile(r"http://newhost\.owm\.io/.*"))
    server_varray_adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken())
    assert server_varray_adapter.ctx.extra["cluster_config"].leader.host == "newhost.owm.io"
    assert str(server_varray_adapter.client.base_url) == "http://newhost.owm.io"


def test_hash_conflict_without_last_modified_header_keeps_the_old_one(
    httpx_mock: HTTPXMock, server_array_adapter: ServerArrayAdapter, mocked_ping: dict, array: Array
):
    """A 412 without the header still applies the config and retries, the stored hash is untouched."""
    client = server_array_adapter.client
    before = client.headers.get(LAST_MODIFIED_HEADER)
    calls = {"array": 0}

    def respond(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("/status"):
            return httpx.Response(200, text=Status.UNMOVED.value)
        calls["array"] += 1
        if calls["array"] == 1:
            return httpx.Response(412, json=mocked_ping)
        return httpx.Response(200, json=array.as_dict)

    httpx_mock.add_callback(respond)
    server_array_adapter.read_meta(array)
    assert calls["array"] == 2
    assert client.headers.get(LAST_MODIFIED_HEADER) == before


# The leader of the cluster of the tests is the node 804E at localhost:8000; the other node of the RAFT is 8040 at
# localhost:8012. A request by a path goes to the leader, the base url of the client.
OLD_LEADER_ID = "8381202B-8C95-487A-B9B5-0B527056804E"
NEW_LEADER_ID = "8381202B-8C95-487A-B9B5-0B5270568040"
OLD_LEADER = "http://localhost:8000"
NEW_LEADER = "http://localhost:8012"
LEADER_COLLECTIONS = re.compile(r"http://localhost:8000/v1/collections$")
NEW_LEADER_PING = re.compile(r"http://localhost:8012/v1/ping$")
NEW_HASH = "Thu, 03 Dec 2026 12:00:00 GMT"
GATEWAY_PAGE = "<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>"

# the answers of the leader that say the request did not reach the RAFT, so it is safe to repeat: the gateway of the
# leader answers 502 (the RAFT instance behind it is down), the connection to the leader is not made; and the words of
# the reason in the message of the error
NOT_REACHED = [
    pytest.param({"status_code": 502, "html": GATEWAY_PAGE}, "status 502", id="502-of-the-gateway"),
    pytest.param(
        {"exception": httpx.ConnectError("[Errno 111] Connection refused")},
        "ConnectError: [Errno 111] Connection refused",
        id="connection-refused",
    ),
    pytest.param({"exception": httpx.ConnectTimeout("timed out")}, "ConnectTimeout: timed out", id="connect-timeout"),
]
# the answers of the leader that are lost after the request was sent, so the request may be applied: the gateway or
# the server answers 504, the read times out, the connection is reset or closed without an answer
ANSWER_LOST = [
    pytest.param({"status_code": 504, "json": {"code": 504, "message": "Gateway Timeout"}}, id="504"),
    pytest.param({"exception": httpx.ReadTimeout("timed out")}, id="read-timeout"),
    pytest.param({"exception": httpx.ReadError("[Errno 104] Connection reset by peer")}, id="reset-on-read"),
    pytest.param(
        {"exception": httpx.RemoteProtocolError("Server disconnected without sending a response.")},
        id="disconnected",
    ),
]
# the answers of the other node of the RAFT to the ping that tell no config of the cluster to take
NO_CONFIG_PINGS = [
    pytest.param({"exception": httpx.ConnectError("[Errno 111] Connection refused")}, id="refused"),
    pytest.param({"exception": httpx.ReadTimeout("timed out")}, id="silent"),
    pytest.param(
        {
            "status_code": 503,
            "json": {"code": 503, "message": "Cluster has no leader at the moment, try again later"},
            "headers": {"Retry-After": "1"},
        },
        id="503-no-leader",
    ),
    pytest.param({"status_code": 502, "html": GATEWAY_PAGE}, id="502-of-its-gateway"),
    pytest.param({"status_code": 200, "json": {"mode": "cluster"}}, id="an-incomplete-config"),
    pytest.param({"status_code": 200, "html": GATEWAY_PAGE}, id="not-json"),
]


def add_answer(httpx_mock: HTTPXMock, answer: dict, **matchers: object) -> None:
    """Mock an answer: an exception of httpx when ``answer`` has one, else a response with its arguments."""
    if "exception" in answer:
        httpx_mock.add_exception(answer["exception"], **matchers)
    else:
        httpx_mock.add_response(**answer, **matchers)


def pings(httpx_mock: HTTPXMock) -> list[str]:
    """Give the urls of the pings the client sent, in their order."""
    return [str(request.url) for request in httpx_mock.get_requests() if request.url.path == "/v1/ping"]


def new_leader_config(mocked_ping: dict) -> dict:
    """Give the ping of the cluster whose leader is the other node of the RAFT now."""
    return {**mocked_ping, "leader_id": NEW_LEADER_ID}


def answered_by_the_new_leader(httpx_mock: HTTPXMock, mocked_ping: dict) -> None:
    """Mock the ping of the other node of the RAFT: it names itself the leader, with a new hash of the config; the
    tests that expect no ping check the pings sent."""
    httpx_mock.add_response(
        method="GET",
        url=NEW_LEADER_PING,
        json=new_leader_config(mocked_ping),
        headers={LAST_MODIFIED_HEADER: NEW_HASH},
        is_optional=True,
    )


def request_or_error(client: HttpxClient, method: str, url: str, token: AbstractToken) -> httpx.Response | Exception:
    """Send a request and give its response, or the error it raised."""
    try:
        return client.request(method, url, json={"name": "test"}, token=token)
    except Exception as e:  # the tests compare the error
        return e


@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_a_leader_not_reached_is_a_refusal_for_the_moment_and_the_new_leader_is_taken(
    answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict, caplog: pytest.LogCaptureFixture
):
    """The request did not reach the RAFT: the config is read from the other node of the RAFT, its new leader becomes
    the base url with the new hash of the config, and the request is refused for LEADER_LOST_RETRY_AFTER seconds."""
    client: HttpxClient = ctx.extra["httpx_client"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with caplog.at_level(logging.ERROR, logger="deker_server_adapters.httpx_client"):
        with pytest.raises(DekerClusterError) as raised:
            client.request("POST", "/v1/collections", json={"name": "test"}, token=DefaultToken())

    assert type(raised.value) is DekerClusterError
    assert raised.value.retry_after == LEADER_LOST_RETRY_AFTER == 1
    assert retry_after(raised.value) == LEADER_LOST_RETRY_AFTER
    message = str(raised.value)
    assert message.startswith(
        f"The leader {OLD_LEADER} was not reached ({reason}), the new leader is {NEW_LEADER}; "
        "the request is safe to repeat"
    )
    assert ("status=502" in message) is (answer.get("status_code") == 502)
    assert ctx.extra["cluster_config"].leader.id == NEW_LEADER_ID
    assert str(client.base_url) == NEW_LEADER
    assert client.headers[LAST_MODIFIED_HEADER] == NEW_HASH
    assert pings(httpx_mock) == [f"{NEW_LEADER}/v1/ping"]
    ping = httpx_mock.get_requests(url=NEW_LEADER_PING)[0]
    assert ping.extensions["timeout"] == httpx.Timeout(LEADER_PING_TIMEOUT).as_dict()
    assert [str(request.url) for request in httpx_mock.get_requests(method="POST")] == [f"{OLD_LEADER}/v1/collections"]
    assert f"The leader {OLD_LEADER} was not reached ({reason}), the new leader is {NEW_LEADER}" in caplog.text


@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_the_loop_of_the_readme_repeats_the_request_on_the_new_leader(
    answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict
):
    """The caller waits retry_after(error) seconds and repeats: the repeated request goes to the new leader."""
    client: HttpxClient = ctx.extra["httpx_client"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)
    httpx_mock.add_response(method="POST", url=f"{NEW_LEADER}/v1/collections", status_code=201)
    waits = []

    for _ in range(3):
        try:
            response = client.request("POST", "/v1/collections", json={"name": "test"})
            break
        except DekerBaseApplicationError as error:
            seconds = retry_after(error)
            assert seconds is not None
            waits.append(seconds)

    assert response.status_code == 201
    assert waits == [LEADER_LOST_RETRY_AFTER]
    assert [str(request.url) for request in httpx_mock.get_requests(method="POST")] == [
        f"{OLD_LEADER}/v1/collections",
        f"{NEW_LEADER}/v1/collections",
    ]
    assert client.headers[LAST_MODIFIED_HEADER] == NEW_HASH
    assert httpx_mock.get_requests(method="POST")[1].headers[LAST_MODIFIED_HEADER] == NEW_HASH


@pytest.mark.parametrize("ping", NO_CONFIG_PINGS)
@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_a_leader_not_reached_is_a_refusal_even_when_no_node_tells_the_config(
    answer: dict, reason: str, ping: dict, httpx_mock: HTTPXMock, ctx: CTX
):
    """No other node of the RAFT tells a config: the cluster has no leader for the client, as with a 503; the config
    of the client stays, the request is refused for LEADER_LOST_RETRY_AFTER seconds."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config, base_url = ctx.extra["cluster_config"], client.base_url
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    add_answer(httpx_mock, ping, method="GET", url=NEW_LEADER_PING)

    with pytest.raises(DekerClusterError) as raised:
        client.request("POST", "/v1/collections", json={"name": "test"})

    assert raised.value.retry_after == LEADER_LOST_RETRY_AFTER
    assert retry_after(raised.value) == LEADER_LOST_RETRY_AFTER
    assert str(raised.value).startswith(
        f"The leader {OLD_LEADER} was not reached ({reason}), no other node of the RAFT told the config of the "
        "cluster; the request is safe to repeat"
    )
    assert ctx.extra["cluster_config"] is config
    assert client.base_url == base_url
    assert LAST_MODIFIED_HEADER not in client.headers
    assert set(pings(httpx_mock)) == {f"{NEW_LEADER}/v1/ping"}


@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_a_leader_not_reached_is_a_refusal_when_the_cluster_still_names_it(
    answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict
):
    """The other node of the RAFT still names the old leader (no new one is elected yet): its config is taken all the
    same, and the request is refused for LEADER_LOST_RETRY_AFTER seconds."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra["cluster_config"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    httpx_mock.add_response(
        method="GET", url=NEW_LEADER_PING, json=mocked_ping, headers={LAST_MODIFIED_HEADER: NEW_HASH}
    )

    with pytest.raises(DekerClusterError) as raised:
        client.request("POST", "/v1/collections", json={"name": "test"})

    assert raised.value.retry_after == LEADER_LOST_RETRY_AFTER
    assert str(raised.value).startswith(
        f"The leader {OLD_LEADER} was not reached ({reason}), the cluster still names it the leader; "
        "the request is safe to repeat"
    )
    assert ctx.extra["cluster_config"] is not config
    assert ctx.extra["cluster_config"].leader.id == OLD_LEADER_ID
    assert str(client.base_url) == OLD_LEADER
    assert client.headers[LAST_MODIFIED_HEADER] == NEW_HASH


def test_the_nodes_of_the_raft_are_asked_one_by_one_until_one_tells_the_config(
    httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict, nodes: list[dict]
):
    """The nodes of the RAFT but the lost leader are asked in the order of the config; the first 200 with a complete
    config is taken and no node after it is asked."""
    third = {**nodes[0], "id": "8381202B-8C95-487A-B9B5-0B5270568041", "port": 8013}
    fourth = {**nodes[0], "id": "8381202B-8C95-487A-B9B5-0B5270568042", "port": 8014}
    config = {**mocked_ping, "raft": [*nodes, third, fourth], "current": [*nodes, third, fourth]}
    apply_config(config, ctx)
    client: HttpxClient = ctx.extra["httpx_client"]
    httpx_mock.add_response(method="POST", url=LEADER_COLLECTIONS, status_code=502, html=GATEWAY_PAGE)
    httpx_mock.add_response(method="GET", url=NEW_LEADER_PING, status_code=503, json={"code": 503})
    httpx_mock.add_response(
        method="GET",
        url=re.compile(r"http://localhost:8013/v1/ping$"),
        json={**config, "leader_id": third["id"]},
        headers={LAST_MODIFIED_HEADER: NEW_HASH},
    )

    with pytest.raises(DekerClusterError) as raised:
        client.request("POST", "/v1/collections", json={"name": "test"})

    assert "the new leader is http://localhost:8013" in str(raised.value)
    assert pings(httpx_mock) == [f"{NEW_LEADER}/v1/ping", "http://localhost:8013/v1/ping"]
    assert ctx.extra["cluster_config"].leader.id == third["id"]
    assert str(client.base_url) == "http://localhost:8013"


@pytest.mark.parametrize("answer", ANSWER_LOST)
def test_a_lost_answer_of_the_leader_is_not_a_refusal_but_the_new_leader_is_taken(
    answer: dict, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict, caplog: pytest.LogCaptureFixture
):
    """The request may be applied: the answer or the error goes to the caller as it is and is never repeated, the
    config is read again so the next request goes to the new leader."""
    client: HttpxClient = ctx.extra["httpx_client"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with caplog.at_level(logging.WARNING, logger="deker_server_adapters.httpx_client"):
        outcome = request_or_error(client, "POST", "/v1/collections", DefaultToken())

    if "exception" in answer:
        assert outcome is answer["exception"]
        assert retry_after(outcome) is None
    else:
        assert isinstance(outcome, httpx.Response)
        assert outcome.status_code == 504
    assert ctx.extra["cluster_config"].leader.id == NEW_LEADER_ID
    assert str(client.base_url) == NEW_LEADER
    assert client.headers[LAST_MODIFIED_HEADER] == NEW_HASH
    assert pings(httpx_mock) == [f"{NEW_LEADER}/v1/ping"]
    assert len(httpx_mock.get_requests(method="POST")) == 1
    assert f"The answer of the leader {OLD_LEADER} was lost" in caplog.text
    assert f"the request may be applied; the leader now: {NEW_LEADER}" in caplog.text


@pytest.mark.parametrize("ping", NO_CONFIG_PINGS)
@pytest.mark.parametrize("answer", ANSWER_LOST)
def test_a_lost_answer_of_the_leader_stays_when_no_node_tells_the_config(
    answer: dict, ping: dict, httpx_mock: HTTPXMock, ctx: CTX, caplog: pytest.LogCaptureFixture
):
    client: HttpxClient = ctx.extra["httpx_client"]
    config, base_url = ctx.extra["cluster_config"], client.base_url
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    add_answer(httpx_mock, ping, method="GET", url=NEW_LEADER_PING)

    with caplog.at_level(logging.WARNING, logger="deker_server_adapters.httpx_client"):
        outcome = request_or_error(client, "POST", "/v1/collections", DefaultToken())

    if "exception" in answer:
        assert outcome is answer["exception"]
    else:
        assert outcome.status_code == 504
    assert ctx.extra["cluster_config"] is config
    assert client.base_url == base_url
    assert set(pings(httpx_mock)) == {f"{NEW_LEADER}/v1/ping"}
    assert "the leader now: unknown, no other node of the RAFT told the config of the cluster" in caplog.text


@pytest.mark.parametrize(("kind", "error"), FIRED_TOKENS)
@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_a_cancelled_operation_sends_no_ping_after_a_leader_not_reached(
    kind: str, error: type[Exception], answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict
):
    """The token is checked before the ping: a cancelled operation stops with its error, nothing is asked, the
    config of the client stays."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra["cluster_config"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with pytest.raises(error):
        client.request("POST", "/v1/collections", json={"name": "test"}, token=fired_token(kind))

    assert pings(httpx_mock) == []
    assert ctx.extra["cluster_config"] is config


@pytest.mark.parametrize(("answer", "reason"), NOT_REACHED)
def test_an_operation_cancelled_during_the_request_sends_no_ping(
    answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict
):
    """The client went away while the leader was asked: the ping is not sent."""
    client: HttpxClient = ctx.extra["httpx_client"]
    token = SimpleToken()
    config = ctx.extra["cluster_config"]

    def cancel_and_fail(request: httpx.Request) -> httpx.Response:
        token.cancel()
        if "exception" in answer:
            raise answer["exception"]
        return httpx.Response(answer["status_code"], html=answer["html"])

    httpx_mock.add_callback(cancel_and_fail, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with pytest.raises(TokenCancelledError):
        client.request("POST", "/v1/collections", json={"name": "test"}, token=token)

    assert pings(httpx_mock) == []
    assert ctx.extra["cluster_config"] is config


@pytest.mark.parametrize(("kind", "error"), FIRED_TOKENS)
@pytest.mark.parametrize("answer", ANSWER_LOST)
def test_a_cancelled_operation_keeps_the_lost_answer_of_the_leader_and_sends_no_ping(
    kind: str,
    error: type[Exception],
    answer: dict,
    httpx_mock: HTTPXMock,
    ctx: CTX,
    mocked_ping: dict,
    caplog: pytest.LogCaptureFixture,
):
    """The request may be applied, so the caller gets its answer or its error, not the cancellation; no ping."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra["cluster_config"]
    add_answer(httpx_mock, answer, method="POST", url=LEADER_COLLECTIONS)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with caplog.at_level(logging.WARNING, logger="deker_server_adapters.httpx_client"):
        outcome = request_or_error(client, "POST", "/v1/collections", fired_token(kind))

    if "exception" in answer:
        assert outcome is answer["exception"]
    else:
        assert outcome.status_code == 504
    assert pings(httpx_mock) == []
    assert ctx.extra["cluster_config"] is config
    assert "the operation is cancelled, the config of the cluster is not read again" in caplog.text


@pytest.mark.parametrize(
    ("answer", "reason"), [*NOT_REACHED, *[pytest.param(*param.values, "", id=param.id) for param in ANSWER_LOST]]
)
def test_a_request_to_a_node_by_its_address_is_left_as_it_was(
    answer: dict, reason: str, httpx_mock: HTTPXMock, ctx: CTX, mocked_ping: dict
):
    """A request to a node of the data by its address (an Array by the hash ring, a lookup, a listing) is not one of
    the leader, even on the host of the leader: its answer or its error goes to the caller as before, no ping."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra["cluster_config"]
    url = f"{OLD_LEADER}/v1/collection/test/array/by-id/1"
    add_answer(httpx_mock, answer, method="POST", url=url)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    outcome = request_or_error(client, "POST", url, DefaultToken())

    if "exception" in answer:
        assert outcome is answer["exception"]
    else:
        assert outcome.status_code == answer["status_code"]
    assert pings(httpx_mock) == []
    assert ctx.extra["cluster_config"] is config


@pytest.mark.parametrize("code", [200, 201, 400, 404, 409, 423, 500, 503])
def test_another_answer_of_the_leader_is_left_as_it_was(code: int, httpx_mock: HTTPXMock, ctx: CTX):
    """Only 502 and 504 of the leader make the client look for the leader; any other answer goes to the caller."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra["cluster_config"]
    httpx_mock.add_response(method="POST", url=LEADER_COLLECTIONS, status_code=code, json={"code": code})

    assert client.request("POST", "/v1/collections", json={"name": "test"}).status_code == code
    assert pings(httpx_mock) == []
    assert ctx.extra["cluster_config"] is config
