import re

import httpx
import pytest

from deker.ctx import CTX
from pytest_httpx import HTTPXMock

from deker_server_adapters.cluster_config import is_config_in_cluster_mode, request_and_apply_config
from deker_server_adapters.consts import LAST_MODIFIED_HEADER
from deker_server_adapters.errors import DekerClusterError, DekerServerError


def test_single_uri_accepts_any_config(ctx: CTX):
    """Without a server list the config only says whether the server happens to be a cluster."""
    assert is_config_in_cluster_mode(None, ctx) is False
    assert is_config_in_cluster_mode({"mode": "single"}, ctx) is False
    assert is_config_in_cluster_mode({"mode": "cluster"}, ctx) is True


def test_single_server_config_is_not_applied(ctx: CTX, httpx_mock: HTTPXMock):
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), json={"mode": "single"})
    request_and_apply_config(ctx)
    assert "cluster_config" not in ctx.extra
    assert ctx.extra["httpx_client"].cluster_mode is False


@pytest.mark.parametrize(
    "body", [pytest.param(b"m", id="not-json"), pytest.param(b"\x80m", id="not-utf-8"), pytest.param(b"", id="empty")]
)
def test_a_config_that_is_not_json_is_ignored(body: bytes, ctx: CTX, httpx_mock: HTTPXMock):
    """A single server uri needs no config: a ping body that is not JSON, not UTF-8 or empty changes nothing."""
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), content=body)
    read_timeout, write_lock_timeout = ctx.config.read_timeout, ctx.config.write_lock_timeout
    request_and_apply_config(ctx)
    assert "cluster_config" not in ctx.extra
    assert ctx.extra["httpx_client"].cluster_mode is False
    assert not ctx.extra["httpx_client"].is_closed
    assert (ctx.config.read_timeout, ctx.config.write_lock_timeout) == (read_timeout, write_lock_timeout)


@pytest.mark.parametrize("body", [b'["mode"]', b'"cluster"', b"null", b"5"])
def test_a_config_that_is_not_a_json_object_is_ignored(body: bytes, ctx: CTX, httpx_mock: HTTPXMock):
    """A single server uri needs no config: a ping body that is JSON but not an object changes nothing."""
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), content=body)
    request_and_apply_config(ctx)
    assert "cluster_config" not in ctx.extra
    assert ctx.extra["httpx_client"].cluster_mode is False


def test_an_incomplete_cluster_config_of_a_single_uri_is_rejected_as_such(ctx: CTX, httpx_mock: HTTPXMock):
    """A server of a single uri that says it is a cluster must send a complete config; it was the wrong text of a
    missing header."""
    httpx_mock.add_response(
        url=re.compile(r".*/v1/ping.*"), json={"mode": "cluster"}, headers={LAST_MODIFIED_HEADER: "foo"}
    )
    with pytest.raises(DekerClusterError) as raised:
        request_and_apply_config(ctx)
    assert str(raised.value) == (
        "Server responded with wrong config. It is not a complete cluster config "
        "\nResponse: status=200, message={'mode': 'cluster'}"
    )
    assert "cluster_config" not in ctx.extra


def test_an_unreachable_server_is_named_with_the_reason(ctx: CTX, httpx_mock: HTTPXMock):
    httpx_mock.add_exception(
        httpx.ConnectError("[Errno -2] Name or service not known"), url=re.compile(r".*/v1/ping.*")
    )
    with pytest.raises(DekerServerError) as info:
        request_and_apply_config(ctx)
    assert str(info.value) == (
        "No DEKER server answered the healthcheck: http://localhost:8000: [Errno -2] Name or service not known"
    )
    assert ctx.extra["httpx_client"].is_closed
