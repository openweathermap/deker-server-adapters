import re

import httpx
import pytest

from deker.ctx import CTX
from deker_tools.hash_ring import HashRing
from pytest_httpx import HTTPXMock

from deker_server_adapters.cluster_config import (
    ClusterConfig,
    apply_config,
    is_config_in_cluster_mode,
    request_and_apply_config,
)
from deker_server_adapters.consts import LAST_MODIFIED_HEADER
from deker_server_adapters.errors import DekerClusterError, DekerServerError


def test_config_without_leader_is_rejected(mocked_ping: dict):
    with pytest.raises(DekerClusterError, match="No leader"):
        ClusterConfig.from_dict({**mocked_ping, "leader_id": "missing"})


def test_the_config_keeps_the_nodes_of_the_raft_sorted_by_their_ids(mocked_ping: dict, nodes: list[dict]):
    """The nodes of the RAFT are kept: the client asks them for the config when the leader is lost."""
    config = ClusterConfig.from_dict({**mocked_ping, "raft": list(reversed(nodes))})

    assert [node.id for node in config.raft] == sorted(node["id"] for node in nodes)
    assert [node.url.raw_url for node in config.raft] == ["http://localhost:8012", "http://localhost:8000"]
    assert config.leader in config.raft


def test_a_config_built_without_the_nodes_of_the_raft_has_none(mocked_ping: dict):
    config = ClusterConfig(mode="cluster", leader=ClusterConfig.from_dict(mocked_ping).leader, current=[])

    assert config.raft == []


def test_target_nodes_build_a_second_ring(ctx: CTX, mocked_ping: dict, nodes: list[dict]):
    apply_config({**mocked_ping, "target": nodes[:1]}, ctx)
    assert isinstance(ctx.extra["hash_ring_target"], HashRing)
    assert ctx.extra["hash_ring_target"].nodes == ctx.extra["cluster_config"].target

    apply_config(mocked_ping, ctx)
    assert ctx.extra["hash_ring_target"] is None


def test_cluster_uri_requires_cluster_mode(ctx: CTX):
    assert is_config_in_cluster_mode({"mode": "cluster"}, ctx) is True
    with pytest.raises(DekerClusterError, match="'mode'"):
        is_config_in_cluster_mode({"mode": "single"}, ctx)
    with pytest.raises(DekerClusterError, match="'mode'"):
        is_config_in_cluster_mode(None, ctx)


def test_failed_healthcheck_closes_the_client(ctx: CTX, httpx_mock: HTTPXMock):
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), status_code=500)
    with pytest.raises(DekerServerError, match="answered the healthcheck with status 500"):
        request_and_apply_config(ctx)
    assert ctx.extra["httpx_client"].is_closed


def test_unreachable_servers_are_named_with_the_reason(ctx: CTX, httpx_mock: HTTPXMock):
    """The error says which servers were asked and why each one did not answer: no traceback is needed to see it."""
    httpx_mock.add_exception(
        httpx.ConnectError("[Errno -2] Name or service not known"), url=re.compile(r".*/v1/ping.*"), is_reusable=True
    )
    with pytest.raises(DekerServerError) as info:
        request_and_apply_config(ctx)
    message = str(info.value)
    assert message.startswith("No DEKER server answered the healthcheck")
    for server in ctx.uri.servers:
        assert f"{server}: [Errno -2] Name or service not known" in message
    assert ctx.extra["httpx_client"].is_closed


@pytest.mark.parametrize(
    "body", [pytest.param(b"m", id="not-json"), pytest.param(b"\x80m", id="not-utf-8"), pytest.param(b"", id="empty")]
)
def test_a_config_that_is_not_json_is_rejected(body: bytes, ctx: CTX, httpx_mock: HTTPXMock):
    """A cluster uri needs the config: a ping body that is not JSON, not UTF-8 or empty is DekerClusterError."""
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), content=body)
    with pytest.raises(DekerClusterError) as raised:
        request_and_apply_config(ctx)
    assert type(raised.value) is DekerClusterError
    assert str(raised.value) == (
        f"Server responded with wrong config. Couldn't parse json \nResponse: status=200, message={body!r}"
    )
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True


@pytest.mark.parametrize("body", [b'["mode"]', b'"cluster"', b"null", b"5"])
def test_a_config_that_is_not_a_json_object_is_rejected(body: bytes, ctx: CTX, httpx_mock: HTTPXMock):
    """A ping body that is JSON but not an object is no config: for a cluster uri it is DekerClusterError, as no config
    at all; it was an AttributeError of Python."""
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), content=body, headers={LAST_MODIFIED_HEADER: "foo"})
    with pytest.raises(DekerClusterError) as raised:
        request_and_apply_config(ctx)
    assert type(raised.value) is DekerClusterError
    assert str(raised.value) == (
        "Server responded with wrong config. Key 'mode' either doesn't exist or its value differs from 'cluster'"
    )
    assert raised.value.__context__ is None


def test_config_without_last_modified_header_is_rejected(ctx: CTX, httpx_mock: HTTPXMock, mocked_ping: dict):
    """A complete config without the header names the header, raised without a chained error."""
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), json=mocked_ping)
    with pytest.raises(DekerClusterError) as raised:
        request_and_apply_config(ctx)
    assert str(raised.value) == (
        f"No last-modified header found in response. \nResponse: status=200, message={mocked_ping}"
    )
    assert raised.value.__context__ is None


@pytest.mark.parametrize(
    ("body", "shown"),
    [
        pytest.param(b'{"mode": "cluster"}', "{'mode': 'cluster'}", id="no-leader-id"),
        pytest.param(
            b'{"mode": "cluster", "leader_id": "a", "raft": [{"id": "a", "host": "h", "port": 1}]}',
            "{'mode': 'cluster', 'leader_id': 'a', 'raft': [{'id': 'a', 'host': 'h', 'port': 1}]}",
            id="no-current-nodes",
        ),
        pytest.param(
            b'{"mode": "cluster", "leader_id": "a", "raft": [{"id": "a", "host": "h", "port": 1, "colour": "red"}], '
            b'"current": []}',
            "{'mode': 'cluster', 'leader_id': 'a', 'raft': [{'id': 'a', 'host': 'h', 'port': 1, 'colour': 'red'}], "
            "'current': []}",
            id="a-node-with-an-unknown-key",
        ),
    ],
)
@pytest.mark.parametrize("header", [True, False])
def test_an_incomplete_config_is_rejected_as_such(
    body: bytes, shown: str, header: bool, ctx: CTX, httpx_mock: HTTPXMock
):
    """A cluster config the client cannot build is DekerClusterError saying so, not that the header is missing; the
    config of the client stays. Without the header the header is named first, as before."""
    headers = {LAST_MODIFIED_HEADER: "foo"} if header else {}
    httpx_mock.add_response(url=re.compile(r".*/v1/ping.*"), content=body, headers=headers)
    config = ctx.extra["cluster_config"]
    with pytest.raises(DekerClusterError) as raised:
        request_and_apply_config(ctx)
    if header:
        assert str(raised.value) == (
            "Server responded with wrong config. It is not a complete cluster config "
            f"\nResponse: status=200, message={shown}"
        )
        assert raised.value.__cause__ is None
        assert raised.value.__suppress_context__ is True
    else:
        assert (
            str(raised.value) == f"No last-modified header found in response. \nResponse: status=200, message={shown}"
        )
    assert ctx.extra["cluster_config"] is config
