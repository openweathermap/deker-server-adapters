import re

import httpx
import pytest

from cantok import DefaultToken
from deker.ctx import CTX
from pytest_httpx import HTTPXMock

from deker_server_adapters.httpx_client import HttpxClient

SERVER_COLLECTIONS = re.compile(r"http://localhost:8000/v1/collections$")


@pytest.mark.parametrize("code", [502, 504])
def test_a_gateway_answer_of_a_single_server_goes_to_the_caller_as_it_was(code: int, httpx_mock: HTTPXMock, ctx: CTX):
    """A single server has no leader to look for: its answer goes to the caller, nothing is pinged."""
    client: HttpxClient = ctx.extra["httpx_client"]
    httpx_mock.add_response(method="POST", url=SERVER_COLLECTIONS, status_code=code, html="<html>gateway</html>")

    response = client.request("POST", "/v1/collections", json={"name": "test"}, token=DefaultToken())

    assert response.status_code == code
    assert [str(request.url) for request in httpx_mock.get_requests()] == ["http://localhost:8000/v1/collections"]
    assert client.cluster_mode is False
    assert "cluster_config" not in ctx.extra


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(httpx.ConnectError("[Errno 111] Connection refused"), id="refused"),
        pytest.param(httpx.ConnectTimeout("timed out"), id="connect-timeout"),
        pytest.param(httpx.ReadTimeout("timed out"), id="read-timeout"),
        pytest.param(httpx.ReadError("[Errno 104] Connection reset by peer"), id="reset-on-read"),
        pytest.param(httpx.RemoteProtocolError("Server disconnected without sending a response."), id="disconnected"),
    ],
)
def test_an_error_of_the_connection_to_a_single_server_goes_to_the_caller_as_it_was(
    error: httpx.TransportError, httpx_mock: HTTPXMock, ctx: CTX
):
    client: HttpxClient = ctx.extra["httpx_client"]
    httpx_mock.add_exception(error, method="POST", url=SERVER_COLLECTIONS)

    with pytest.raises(type(error)) as raised:
        client.request("POST", "/v1/collections", json={"name": "test"}, token=DefaultToken())

    assert raised.value is error
    assert [str(request.url) for request in httpx_mock.get_requests()] == ["http://localhost:8000/v1/collections"]
    assert "cluster_config" not in ctx.extra
