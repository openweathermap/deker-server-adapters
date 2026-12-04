import logging
import re

from collections.abc import Generator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import httpx
import pytest

from deker.ctx import CTX
from pytest_httpx import HTTPXMock

from tests.conftest import CLUSTER_MODE

from deker_server_adapters.consts import KEEPALIVE_EXPIRY, TOO_LARGE_ERROR_MESSAGE
from deker_server_adapters.errors import DekerClusterError, DekerDataPointsLimitError
from deker_server_adapters.httpx_client import HttpxClient

DROPPED = [
    pytest.param(httpx.RemoteProtocolError("Server disconnected without sending a response."), id="disconnected"),
    pytest.param(httpx.ReadError("[Errno 104] Connection reset by peer"), id="reset-on-read"),
    pytest.param(httpx.WriteError("[Errno 32] Broken pipe"), id="broken-pipe"),
    pytest.param(httpx.ConnectError("[Errno 111] Connection refused"), id="refused"),
]


@pytest.mark.parametrize("method", ["GET", "HEAD", "PUT", "DELETE"])
@pytest.mark.parametrize("error", DROPPED)
def test_an_idempotent_request_is_repeated_once_on_a_dropped_connection(
    httpx_mock: HTTPXMock, ctx: CTX, caplog: pytest.LogCaptureFixture, method: str, error: httpx.TransportError
):
    client: HttpxClient = ctx.extra["httpx_client"]
    url = re.compile(r".*/v1/collection/test$")
    httpx_mock.add_exception(error, method=method, url=url)
    httpx_mock.add_response(status_code=200, method=method, url=url, json={"name": "test"})

    with caplog.at_level(logging.WARNING, logger="deker_server_adapters.httpx_client"):
        response = client.request(method, "/v1/collection/test")

    assert response.status_code == 200
    assert len(httpx_mock.get_requests(method=method)) == 2
    assert "repeated once" in caplog.text


@pytest.mark.parametrize("error", DROPPED)
def test_a_post_is_not_repeated_on_a_dropped_connection(
    httpx_mock: HTTPXMock, ctx: CTX, error: httpx.TransportError, mode: str
):
    """In a cluster a POST by a path goes to the leader: a connection to it not made is the refusal of a lost leader,
    DekerClusterError, see the tests of the cluster; any other error goes to the caller as it is."""
    client: HttpxClient = ctx.extra["httpx_client"]
    url = re.compile(r".*/v1/collections$")
    httpx_mock.add_exception(error, method="POST", url=url)
    expected = DekerClusterError if mode == CLUSTER_MODE and isinstance(error, httpx.ConnectError) else type(error)

    with pytest.raises(expected):
        client.request("POST", "/v1/collections", json={"name": "test"})

    assert len(httpx_mock.get_requests(method="POST")) == 1


def test_a_request_dropped_twice_fails(httpx_mock: HTTPXMock, ctx: CTX):
    client: HttpxClient = ctx.extra["httpx_client"]
    url = re.compile(r".*/v1/collection/test$")
    httpx_mock.add_exception(httpx.RemoteProtocolError("Server disconnected without sending a response."), url=url)
    httpx_mock.add_exception(httpx.RemoteProtocolError("Server disconnected without sending a response."), url=url)

    with pytest.raises(httpx.RemoteProtocolError):
        client.request("GET", "/v1/collection/test")

    # a cluster pings the other node of the RAFT for the leader after the lost answer, see the tests of the cluster
    assert len(httpx_mock.get_requests(method="GET", url=url)) == 2


def test_a_streamed_request_is_repeated_too(httpx_mock: HTTPXMock, ctx: CTX):
    client: HttpxClient = ctx.extra["httpx_client"]
    url = re.compile(r".*/data$")
    httpx_mock.add_exception(httpx.ReadError("[Errno 104] Connection reset by peer"), url=url)
    httpx_mock.add_response(status_code=200, url=url, content=b"\x00\x01")

    response = client.request("GET", "/v1/collection/test/array/by-id/1/subset/[:]/data", stream=True)

    assert response.read() == b"\x00\x01"
    assert len(httpx_mock.get_requests(method="GET")) == 2


def test_the_client_lets_its_connections_go_before_the_server_does():
    """The server holds an idle connection 75 seconds; the client drops its own earlier, so it never writes into a
    connection the server has just closed."""
    assert KEEPALIVE_EXPIRY < 75


def test_the_auth_of_a_request_still_reaches_the_server(httpx_mock: HTTPXMock, ctx: CTX):
    """The request is built and sent in two steps now; the auth and the redirect arguments of httpx are kept."""
    client: HttpxClient = ctx.extra["httpx_client"]
    url = re.compile(r".*/v1/collection/test$")
    httpx_mock.add_response(status_code=200, url=url, match_headers={"Authorization": "Basic dTpw"})

    assert client.get("/v1/collection/test", auth=("u", "p"), follow_redirects=False).status_code == 200


class DroppingHandler(BaseHTTPRequestHandler):
    """An HTTP/1.1 server that answers the first request of a connection and drops the connection on the second.

    This is what a client sees when the server closed a kept-alive connection while the client was sending into it:
    the request leaves the socket fine and the connection ends without a response.
    """

    protocol_version = "HTTP/1.1"
    requests: list[tuple[str, int]] = []  # the method and the number of the request on its connection

    def do_GET(self) -> None:  # noqa: N802  # the name is the contract of the base class
        self.answer("GET")

    def do_POST(self) -> None:  # noqa: N802
        self.answer("POST")

    def answer(self, method: str) -> None:
        """Answer the first request of the connection, drop the second.

        :param method: the method of the request
        """
        number = getattr(self, "number", 0) + 1
        self.number = number
        self.requests.append((method, number))
        if number > 1:
            self.close_connection = True
            return
        body = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        """Keep the test output clean."""


@pytest.fixture
def dropping_server() -> Generator[str, None, None]:
    """A real server that drops the second request of every connection; yields its base url."""
    DroppingHandler.requests = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), DroppingHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_a_stale_kept_alive_connection_is_replaced_against_a_real_socket(dropping_server: str, ctx: CTX):
    """The second GET over a kept-alive connection the server dropped succeeds on a new connection."""
    with HttpxClient(base_url=dropping_server) as client:
        client.ctx = ctx
        assert client.get("/v1/ping").status_code == 200
        assert client.get("/v1/ping").status_code == 200
    assert DroppingHandler.requests == [("GET", 1), ("GET", 2), ("GET", 1)]


def test_a_post_over_a_stale_kept_alive_connection_fails_against_a_real_socket(dropping_server: str, ctx: CTX):
    """A POST is not repeated: the client sees the dropped connection as the error it is."""
    with HttpxClient(base_url=dropping_server) as client:
        client.ctx = ctx
        assert client.get("/v1/ping").status_code == 200
        with pytest.raises(httpx.RemoteProtocolError):
            client.post("/v1/collections", json={})
    assert DroppingHandler.requests == [("GET", 1), ("POST", 2)]


@pytest.mark.parametrize(
    ("headers", "warning"),
    [
        pytest.param(
            {"X-Deker-Timeout": "300", "X-Deker-Timeout-Capped": "1000"},
            "The server cut the timeout of GET /v1/collection/test/arrays down: 1000 s asked, 300 s applied",
            id="capped",
        ),
        pytest.param({"X-Deker-Timeout": "1000"}, None, id="applied-as-asked"),
        pytest.param({}, None, id="a-route-without-a-timeout"),
    ],
)
def test_a_timeout_cut_down_by_the_server_is_a_warning(
    headers: dict,
    warning: str | None,
    httpx_mock: HTTPXMock,
    ctx: CTX,
    caplog: pytest.LogCaptureFixture,
):
    client: HttpxClient = ctx.extra["httpx_client"]
    httpx_mock.add_response(url=re.compile(r".*/v1/collection/test/arrays.*"), headers=headers, json=[])

    with caplog.at_level(logging.WARNING, logger="deker_server_adapters.httpx_client"):
        response = client.request("GET", "/v1/collection/test/arrays", params={"timeout": "1000"})

    assert response.status_code == 200
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warnings == ([warning] if warning else [])


# bodies of a 412 or a 421 the cluster config cannot be built from, and how DekerClusterError shows them after
# "message=": the JSON, or the first bytes of the body as bytes
BROKEN_CONFIGS = [
    pytest.param(b'{"code": 412, "message": "stale"}', "{'code': 412, 'message': 'stale'}", id="an-error-of-a-proxy"),
    pytest.param(b'{"mode": "cluster"}', "{'mode': 'cluster'}", id="no-leader-id"),
    pytest.param(
        b'{"mode": "cluster", "leader_id": "a", "raft": [{"id": "a", "host": "h", "port": 1}]}',
        "{'mode': 'cluster', 'leader_id': 'a', 'raft': [{'id': 'a', 'host': 'h', 'port': 1}]}",
        id="no-current-nodes",
    ),
    pytest.param(
        b'{"leader_id": "a", "raft": [{"id": "a", "host": "h", "port": 1}], "current": []}',
        "{'leader_id': 'a', 'raft': [{'id': 'a', 'host': 'h', 'port': 1}], 'current': []}",
        id="no-mode",
    ),
    pytest.param(
        b'{"mode": "cluster", "leader_id": "a", "raft": [{"id": "a", "host": "h", "port": 1, "colour": "red"}], '
        b'"current": []}',
        "{'mode': 'cluster', 'leader_id': 'a', 'raft': [{'id': 'a', 'host': 'h', 'port': 1, 'colour': 'red'}], "
        "'current': []}",
        id="a-node-with-an-unknown-key",
    ),
    pytest.param(
        b'{"mode": "cluster", "leader_id": "a", "raft": ["a"], "current": []}',
        "{'mode': 'cluster', 'leader_id': 'a', 'raft': ['a'], 'current': []}",
        id="a-node-not-an-object",
    ),
    pytest.param(
        b'{"mode": "cluster", "leader_id": "a", "raft": 5, "current": []}',
        "{'mode': 'cluster', 'leader_id': 'a', 'raft': 5, 'current': []}",
        id="the-nodes-not-a-list",
    ),
    pytest.param(b'["leader_id"]', "['leader_id']", id="a-json-list"),
    pytest.param(b"stale", "b'stale'", id="not-json"),
    pytest.param(b"\x80stale", "b'\\x80stale'", id="not-utf-8"),
    pytest.param(b"", "b''", id="empty"),
]


@pytest.mark.parametrize("status", [412, 421])
@pytest.mark.parametrize(("body", "shown"), BROKEN_CONFIGS)
def test_a_broken_config_of_a_stale_or_a_non_leader_answer_is_the_cluster_error(
    status: int, body: bytes, shown: str, httpx_mock: HTTPXMock, ctx: CTX
):
    """A 412 or a 421 whose body is not a complete cluster config is DekerClusterError with the body, raised without a
    chained error; the config of the client stays, the request is not repeated."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config, base_url = ctx.extra.get("cluster_config"), client.base_url
    httpx_mock.add_response(status_code=status, url=re.compile(r".*/v1/collection/test$"), content=body)

    with pytest.raises(DekerClusterError) as raised:
        client.request("PUT", "/v1/collection/test", retry_on_hash_failure=True)

    assert type(raised.value) is DekerClusterError
    assert str(raised.value) == (
        "Server responded with wrong config. It is not a complete cluster config "
        f"\nResponse: status={status}, message={shown}"
    )
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True
    assert ctx.extra.get("cluster_config") is config
    assert client.base_url == base_url
    assert len(httpx_mock.get_requests(method="PUT")) == 1


@pytest.mark.parametrize("status", [412, 421])
def test_a_config_without_its_leader_among_the_nodes_is_the_cluster_error(status: int, httpx_mock: HTTPXMock, ctx: CTX):
    """A config whose leader is not among the nodes is DekerClusterError, as at the ping; the config stays."""
    client: HttpxClient = ctx.extra["httpx_client"]
    config = ctx.extra.get("cluster_config")
    body = {"mode": "cluster", "leader_id": "z", "raft": [{"id": "a", "host": "h", "port": 1}], "current": []}
    httpx_mock.add_response(status_code=status, url=re.compile(r".*/v1/collection/test$"), json=body)

    with pytest.raises(DekerClusterError) as raised:
        client.request("PUT", "/v1/collection/test", retry_on_hash_failure=True)

    assert str(raised.value) == "No leader has been found"
    assert ctx.extra.get("cluster_config") is config


@pytest.mark.parametrize(
    ("body", "refused"),
    [
        pytest.param(b'{"class": "DekerMemoryError", "message": "m"}', False, id="the-memory-of-the-server"),
        pytest.param(b'{"class": "DekerDatapointError"}', True, id="other-class"),
        pytest.param(b'{"code": 413}', True, id="no-class"),
        pytest.param(b'["DekerMemoryError"]', True, id="a-json-list"),
        pytest.param(b"DekerMemoryError", True, id="not-json"),
        pytest.param(b"\x80DekerMemoryError", True, id="not-utf-8"),
        pytest.param(b"", True, id="empty"),
    ],
)
def test_a_too_large_answer_is_the_limit_error_whatever_its_body(
    body: bytes, refused: bool, httpx_mock: HTTPXMock, ctx: CTX
):
    """A 413 is DekerDataPointsLimitError unless its JSON names DekerMemoryError of the server, which is returned to
    the adapter; a body that is not such JSON never raises an error of the parser."""
    client: HttpxClient = ctx.extra["httpx_client"]
    httpx_mock.add_response(status_code=413, url=re.compile(r".*/v1/collection/test$"), content=body)
    if refused:
        with pytest.raises(DekerDataPointsLimitError) as raised:
            client.request("GET", "/v1/collection/test")
        assert type(raised.value) is DekerDataPointsLimitError
        assert str(raised.value) == TOO_LARGE_ERROR_MESSAGE
        assert raised.value.__context__ is None
    else:
        assert client.request("GET", "/v1/collection/test").status_code == 413
