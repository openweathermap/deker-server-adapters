import json
import logging
import re
import warnings

from functools import partial
from typing import Any
from urllib.parse import unquote
from uuid import uuid4

import httpx
import numpy as np
import pytest

from cantok import DefaultToken, SimpleToken
from deker import AttributeSchema, DimensionSchema, VArraySchema
from deker.arrays import VArray
from deker.collection import Collection
from deker.ctx import CTX
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayTypeError,
    DekerAttributesError,
    DekerCancelledError,
    DekerCollectionNotExistsError,
    DekerLockError,
    DekerTimeoutError,
    DekerValidationError,
    DekerVSubsetError,
)
from deker.tools.decorators import NOT_EXISTING_ERRORS
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter
from deker_tools.cancel import TokenCancelledError, cancellation_scope, write_token
from deker_tools.slices import slices_to_str
from deker_tools.typings import Sentinel, SentinelType
from pytest_httpx import HTTPXMock

from tests.conftest import (
    ATTRIBUTE_TYPES,
    BROKEN_BODY_TEXT,
    BROKEN_LISTS_OF_SUCCESS,
    BROKEN_OBJECTS_OF_SUCCESS,
    CLEARING_LOOKALIKE_WRITES,
    CLIENT_TIMEOUTS,
    CLUSTER_MODE,
    DELETION_TIMEOUTS,
    FIRED_TOKENS,
    NOT_FOUND_ANSWERS,
    NOT_FOUND_MESSAGE,
    REFUSED_ANSWERS,
    REFUSED_MESSAGE,
    array_operation_kwargs,
    cancel_and_answer,
    fired_token,
    write_kwargs,
)
from tests.params.slices import invalid_index_params, valid_index_params

from deker_server_adapters import retry_after
from deker_server_adapters.array_adapter import ServerArrayAdapter
from deker_server_adapters.collection_adapter import ServerCollectionAdapter
from deker_server_adapters.consts import LEADER_LOST_RETRY_AFTER
from deker_server_adapters.errors import DekerClusterError, DekerServerError
from deker_server_adapters.factory import AdaptersFactory
from deker_server_adapters.varray_adapter import ServerVarrayAdapter


def test_create_success(
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    varray: VArray,
    server_array_adapter: ServerArrayAdapter,
    varray_collection: Collection,
):
    instance_id = str(uuid4())
    httpx_mock.add_response(status_code=201, json={"id": instance_id})
    with pytest.warns(DeprecationWarning, match="3.0.0"):
        array = server_varray_adapter.create(
            {
                **varray.as_dict,
                "adapter": server_varray_adapter,
                "array_adapter": server_array_adapter,
                "collection": varray_collection,
            },
            timeout=Sentinel,
            token=DefaultToken(),
        )
    assert isinstance(array, VArray)
    assert array.id == instance_id


def test_create_from_varray_instance(httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, varray: VArray):
    """A VArray instance is sent as is and returned as is, without any warning."""
    httpx_mock.add_response(url=re.compile(r".*/varrays$"), status_code=201, json={"id": varray.id})
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert server_varray_adapter.create(varray, timeout=Sentinel, token=DefaultToken()) is varray
    request = httpx_mock.get_requests()[-1]
    assert request.method == "POST"
    assert json.loads(request.content)["id_"] == varray.id


@pytest.mark.parametrize("status_code", [200, 400, 404, 500])
def test_create_from_varray_instance_fails_on_any_status_but_created(
    httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, varray: VArray, status_code: int
):
    httpx_mock.add_response(url=re.compile(r".*/varrays$"), status_code=status_code, json={"id": varray.id})
    with pytest.raises(DekerServerError):
        server_varray_adapter.create(varray, timeout=Sentinel, token=DefaultToken())


def test_create_from_dict_builds_the_varray_from_the_response(
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    varray: VArray,
    server_array_adapter: ServerArrayAdapter,
    varray_collection: Collection,
):
    instance_id = str(uuid4())
    httpx_mock.add_response(url=re.compile(r".*/varrays$"), status_code=201, json={"id": instance_id})
    with pytest.warns(DeprecationWarning, match="3.0.0"):
        created = server_varray_adapter.create_from_dict(
            {
                **varray.as_dict,
                "adapter": server_varray_adapter,
                "array_adapter": server_array_adapter,
                "collection": varray_collection,
                "id_": None,
            },
            timeout=Sentinel,
            token=DefaultToken(),
        )
    assert isinstance(created, VArray)
    assert created.id == instance_id


def test_create_fails_no_id(
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    varray: VArray,
    server_array_adapter: ServerArrayAdapter,
    varray_collection: Collection,
):
    httpx_mock.add_response(status_code=201)
    with pytest.raises(DekerServerError), pytest.warns(DeprecationWarning, match="3.0.0"):
        server_varray_adapter.create(
            {
                **varray.as_dict,
                "adapter": server_varray_adapter,
                "array_adapter": server_array_adapter,
                "collection": varray_collection,
            },
            timeout=Sentinel,
            token=DefaultToken(),
        )


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("create", ()),
        ("delete", ()),
        ("read_meta", ()),
        ("clear", (np.index_exp[:],)),
        ("update_meta_custom_attributes", ({"foo": "bar"},)),
        ("read_data", (np.index_exp[:])),
        ("update", (np.index_exp[:], np.zeros(shape=(1,), dtype=np.int64))),
    ],
)
def test_collection_raises_500(
    method: str,
    args: tuple,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
):
    """Test creation of collection."""
    httpx_mock.add_response(status_code=500)
    with pytest.raises(DekerServerError):
        getattr(server_varray_adapter, method)(varray, *args, **array_operation_kwargs(method))


def test_read_meta_success(varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter):
    httpx_mock.add_response(json=varray.as_dict, url=re.compile(r".*varray.*"))
    assert server_varray_adapter.read_meta(varray) == json.loads(json.dumps(varray.as_dict))


def test_update_meta_success(varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter):
    httpx_mock.add_response(url=re.compile(r".*varray.*"))
    assert (
        server_varray_adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken()) is None
    )


@pytest.mark.parametrize(("background", "waits"), DELETION_TIMEOUTS)
@pytest.mark.parametrize("client_timeout", CLIENT_TIMEOUTS)
@pytest.mark.parametrize("empty_trash", [False, True])
def test_delete_sends_the_background_and_the_timeout_of_a_deletion(
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    background: bool,
    waits: dict,
    client_timeout: httpx.Timeout,
    empty_trash: bool,
):
    """One request deletes the whole VArray on the server, which empties its trash by the background of the request.

    The request waits by the background, whatever timeout the http client has; the client of the fixtures is built
    for this test alone.
    """
    server_varray_adapter.client.timeout = client_timeout
    httpx_mock.add_response(url=re.compile(r".*varray.*"))
    assert (
        server_varray_adapter.delete(varray, background=background, _empty_trash=empty_trash, token=DefaultToken())
        is None
    )
    (sent,) = (r for r in httpx_mock.get_requests() if r.method == "DELETE")
    assert sent.url.path.endswith(f"/varray/by-id/{varray.id}")
    assert dict(sent.url.params) == {"background": str(background).lower()}
    assert sent.extensions["timeout"] == waits


def test_delete_main_file_sends_nothing(
    varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter
):
    """The request of ``delete`` has deleted the json file of the VArray on the server already."""
    sent = len(httpx_mock.get_requests())
    for background, empty_trash in ((False, True), (True, False)):
        assert server_varray_adapter.delete_main_file(varray, background=background, _empty_trash=empty_trash) is None
    assert httpx_mock.get_requests()[sent:] == []


def test_read_data_success(
    varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, mock_status: None
):
    data = np.zeros(shape=(1,))
    httpx_mock.add_response(content=data.tobytes(), url=re.compile(r".*varray.*"))
    assert server_varray_adapter.read_data(varray, np.index_exp[:], timeout=Sentinel, token=DefaultToken()) == data


def test_update_success(
    varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, mock_status: None
):
    data = np.zeros(shape=(1,), dtype=varray.dtype)
    httpx_mock.add_response(url=re.compile(r".*varray.*"))
    assert server_varray_adapter.update(varray, np.index_exp[:], data, timeout=Sentinel, token=DefaultToken()) is None


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(np.array([7], dtype=np.int64), id="ndarray"),
        pytest.param([7], id="list"),
        pytest.param(7, id="int"),
    ],
)
def test_update_sends_the_data_cast_to_the_varray_dtype(
    varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, mock_status: None, data
):
    httpx_mock.add_response(url=re.compile(r".*varray.*"))
    server_varray_adapter.update(varray, np.index_exp[:], data, timeout=Sentinel, token=DefaultToken())
    request = httpx_mock.get_requests()[-1]
    assert request.method == "PUT"
    assert request.content == np.array([7], dtype=varray.dtype).tobytes()


@pytest.mark.parametrize(
    ("data", "error"),
    [
        pytest.param(np.zeros((1,), dtype=np.float64), DekerArrayTypeError, id="wrong-dtype"),
        pytest.param(1.5, DekerArrayTypeError, id="float-into-int"),
        pytest.param(np.zeros((2,), dtype=np.int64), IndexError, id="wrong-shape"),
    ],
)
def test_update_rejects_invalid_data_before_any_request(
    varray: VArray, httpx_mock: HTTPXMock, server_varray_adapter: ServerVarrayAdapter, data, error
):
    """No status check and no PUT: the data is rejected before the adapter touches the network."""
    with pytest.raises(error):
        server_varray_adapter.update(varray, np.index_exp[:], data, timeout=Sentinel, token=DefaultToken())
    assert not [request for request in httpx_mock.get_requests() if request.method == "PUT"]


def varray_requests(httpx_mock: HTTPXMock) -> list[httpx.Request]:
    """The requests of the VArray routes: the ping of the factory and the status checks of a rebalancing left out."""
    return [r for r in httpx_mock.get_requests() if "/varray" in r.url.path and not r.url.path.endswith("/status")]


@pytest.mark.parametrize("background", [False, True])
def test_clear_success(
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mock_status: None,
    background: bool,
):
    """A clearing is the JSON body ``[]``: the body and its ``application/json`` type together make a clearing.

    The server clears a region only for ``[]`` of the JSON type: the same two bytes sent as
    ``application/octet-stream`` are the data of a write (see the test of the writes whose bytes are ``[]``),
    and empty bytes are refused with 400.
    """
    httpx_mock.add_response(url=re.compile(r".*varray.*"))
    assert (
        server_varray_adapter.clear(
            varray, np.index_exp[:], timeout=Sentinel, background=background, _empty_trash=True, token=DefaultToken()
        )
        is None
    )
    (sent,) = (request for request in varray_requests(httpx_mock) if request.method == "PUT")
    assert sent.content == b"[]"
    assert sent.headers["Content-Type"] == "application/json"
    # nothing else of the request changed: the same parameter of the background, no timeout of the call
    assert dict(sent.url.params) == {"background": str(background).lower()}


def one_axis_varray(
    dtype: type, size: int, adapter_factory: AdaptersFactory, collection_adapter: ServerCollectionAdapter
) -> VArray:
    """Build a VArray of one axis of the size and of the dtype, of one Array, with the adapters of the factory.

    :param dtype: the dtype of the VArray
    :param size: the size of its only axis
    :param adapter_factory: the factory of the adapters of the test
    :param collection_adapter: the collection adapter of the test
    :returns: the VArray
    """
    collection = Collection(
        name="test",
        schema=VArraySchema(dimensions=[DimensionSchema(name="x", size=size)], dtype=dtype, vgrid=(1,)),
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )
    return VArray(
        collection=collection,
        adapter=adapter_factory.get_varray_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        array_adapter=adapter_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes={},
        custom_attributes={},
        id_=str(uuid4()),
    )


@pytest.mark.parametrize(("dtype", "values", "lookalike"), CLEARING_LOOKALIKE_WRITES)
def test_update_whose_bytes_are_the_clearing_body_is_sent_as_data(
    adapter_factory: AdaptersFactory,
    collection_adapter: ServerCollectionAdapter,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    mock_status: None,
    dtype: type,
    values: list[int],
    lookalike: bool,
):
    """A write whose bytes are ``[]`` goes as the bytes of ``application/octet-stream``, never as a clearing.

    Why the case exists: the bytes of this write, 0x5B 0x5D, are the body of a clearing, ``[]``. Without the content
    type a server cannot tell this write from a clearing: it filled the region with the fill value and answered 200,
    the values 91 and 93 (uint8, int8) or 23899 (int16, uint16) were lost silently.
    """
    # the parameters are checked themselves: these values in this dtype are, or are not, the two bytes of ``[]``
    expected = np.array(values, dtype=dtype)
    assert (expected.tobytes() == b"[]") is lookalike
    varray = one_axis_varray(dtype, len(values), adapter_factory, collection_adapter)
    httpx_mock.add_response(url=re.compile(r".*varray.*"))

    server_varray_adapter.update(varray, np.index_exp[:], values, timeout=Sentinel, token=DefaultToken())

    (sent,) = (request for request in varray_requests(httpx_mock) if request.method == "PUT")
    assert sent.headers["Content-Type"] == "application/octet-stream"
    assert sent.content == expected.tobytes()
    # a write sends no parameter of a clearing
    assert "background" not in sent.url.params


def test_iter_success(
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
):
    httpx_mock.add_response(url=re.compile(server_varray_adapter.collection_path.raw_url), json=[varray.as_dict])
    arrays = []
    for array_ in server_varray_adapter:
        arrays.append(array_)

    assert arrays == [json.loads(json.dumps(varray.as_dict))]


def test_read_data_single_number(
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    collection: Collection,
    mock_status: None,
):
    data = np.zeros(shape=(1,))
    httpx_mock.add_response(content=data.tobytes(), url=re.compile(r".*array.*"))
    assert server_varray_adapter.read_data(varray, np.index_exp[0], timeout=Sentinel, token=DefaultToken()) == data[0]


@pytest.mark.parametrize("index_exp", valid_index_params)
def test_read_data_asks_the_server_for_the_bounds_as_positions(bounds_varray: VArray, httpx_mock: HTTPXMock, index_exp):
    """The bounds string of the request carries the positions of the subset, and the body streams into its shape.

    A label, a datetime or a timedelta is converted to positions by the subset, before the adapter: the server
    never sees them.
    """
    subset = bounds_varray[index_exp]
    shape = np.shape(np.empty(subset.shape))
    expected = np.arange(np.prod(shape), dtype=bounds_varray.dtype).reshape(shape)
    httpx_mock.add_response(content=expected.tobytes(), url=re.compile(r".*varray.*"))

    result = bounds_varray._adapter.read_data(bounds_varray, subset.bounds, timeout=Sentinel, token=DefaultToken())

    request = httpx_mock.get_requests()[-1]
    assert unquote(request.url.path).endswith(f"/subset/{slices_to_str(subset.bounds)}/data")
    assert np.shape(result) == shape
    assert np.array_equal(result, expected)


@pytest.mark.parametrize("index_exp", valid_index_params)
def test_update_sends_the_region_of_the_bounds(bounds_varray: VArray, httpx_mock: HTTPXMock, index_exp):
    """The bounds string of the request carries the positions of the subset, the body is the region of its shape."""
    subset = bounds_varray[index_exp]
    shape = np.shape(np.empty(subset.shape))
    data = np.arange(np.prod(shape), dtype=bounds_varray.dtype).reshape(shape)
    httpx_mock.add_response(url=re.compile(r".*varray.*"))

    bounds_varray._adapter.update(bounds_varray, subset.bounds, data, timeout=Sentinel, token=DefaultToken())

    request = httpx_mock.get_requests()[-1]
    assert request.method == "PUT"
    assert unquote(request.url.path).endswith(f"/subset/{slices_to_str(subset.bounds)}/data")
    assert request.content == data.tobytes()


@pytest.mark.parametrize("index_exp", invalid_index_params)
def test_invalid_bounds_never_reach_the_server(bounds_varray: VArray, httpx_mock: HTTPXMock, index_exp):
    """What DEKER refuses as bounds is refused by the subset, before any request."""
    with pytest.raises((IndexError, TypeError, ValueError, DekerValidationError)):
        bounds_varray[index_exp]
    assert not [request for request in httpx_mock.get_requests() if "/subset/" in request.url.path]


HELD_METHODS = [
    ("delete", ()),
    ("read_meta", ()),
    ("clear", (np.index_exp[:],)),
    ("update_meta_custom_attributes", ({"foo": "bar"},)),
    ("read_data", (np.index_exp[:],)),
    ("update", (np.index_exp[:], np.zeros(shape=(1,), dtype=np.int64))),
]
# the data methods of a VArray ask the node for the status of the file during a rebalancing, the others do not
STATUS_CHECKING_METHODS = {"clear", "read_data", "update"}


@pytest.mark.parametrize("lookup", ["by-id", "by-primary"])
def test_held_array_lookup_raises_the_lock_error_of_deker(
    lookup: str,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray_collection: Collection,
    varray_collection_with_primary_attributes: Collection,
    primary_attributes: dict,
):
    """A 423 on a lookup is DekerLockError with the message of the server: a reader has met a writer."""
    message = "Array 0f8e is locked for update operation, cannot be read."
    httpx_mock.add_response(status_code=423, json={"code": 423, "message": message}, url=re.compile(rf".*/{lookup}/.*"))
    with pytest.raises(DekerLockError, match=re.escape(message)):
        if lookup == "by-id":
            server_varray_adapter.get_by_id("id", varray_collection, server_varray_adapter, None)
        else:
            server_varray_adapter.get_by_primary_attributes(
                primary_attributes,
                varray_collection_with_primary_attributes.varray_schema,
                varray_collection_with_primary_attributes,
                server_varray_adapter,
                None,
            )


@pytest.mark.parametrize(("method", "args"), HELD_METHODS)
def test_held_array_raises_the_lock_error_of_deker(
    method: str,
    args: tuple,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
    request: pytest.FixtureRequest,
    mode: str,
):
    """A 423 of the server is DekerLockError with the message of the server, as a held array raises locally."""
    if mode == CLUSTER_MODE and method in STATUS_CHECKING_METHODS:
        request.getfixturevalue("mocked_filestatus_check_unmoved")
    message = "Array 0f8e is locked for update operation, cannot be read."
    httpx_mock.add_response(status_code=423, json={"code": 423, "message": message}, url=re.compile(r".*varray.*"))
    with pytest.raises(DekerLockError, match=re.escape(message)):
        getattr(server_varray_adapter, method)(varray, *args, **array_operation_kwargs(method))


def test_written_partly_raises_the_group_error_of_deker(
    server_varray_adapter: ServerVarrayAdapter, httpx_mock: HTTPXMock, varray: VArray, mock_status: None
):
    """A 409 of the data route is DekerVSubsetError with the counts of the server; the causes stay on the server."""
    message = "VArray(0f8e)[:] is written partly: 1 of 8 Arrays failed, the others are written"
    httpx_mock.add_response(status_code=409, json={"code": 409, "message": message}, url=re.compile(r".*varray.*"))
    with pytest.raises(DekerVSubsetError, match=re.escape(message)) as info:
        server_varray_adapter.update(
            varray, np.index_exp[:], np.zeros(shape=(1,), dtype=np.int64), timeout=Sentinel, token=DefaultToken()
        )
    assert info.value.exceptions == []


UNAVAILABLE_ANSWERS = [
    pytest.param(
        "Cluster has no leader at the moment, try again later", "ClusterUnavailableError", "1", 1, id="no-leader"
    ),
    pytest.param("Cluster is rebalancing, try again later", "ClusterRebalancingError", "10", 10, id="rebalancing"),
    pytest.param("Node is out of sync and restarting, use another node", "RAFTNodeDesyncError", "5", 5, id="desync"),
    pytest.param("Service unavailable", "", None, None, id="a-proxy-without-the-header"),
]


@pytest.mark.parametrize(("method", "args"), HELD_METHODS)
@pytest.mark.parametrize(("message", "class_", "header", "retry_after"), UNAVAILABLE_ANSWERS)
def test_unavailable_raises_the_cluster_error_with_the_delay(
    method: str,
    args: tuple,
    message: str,
    class_: str,
    header: str | None,
    retry_after: int | None,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
    request: pytest.FixtureRequest,
    mode: str,
    caplog: pytest.LogCaptureFixture,
):
    """A 503 is DekerClusterError with the phrase of the server and the seconds of Retry-After; nothing is retried."""
    if mode == CLUSTER_MODE and method in STATUS_CHECKING_METHODS:
        request.getfixturevalue("mocked_filestatus_check_unmoved")
    headers = {"Retry-After": header} if header else {}
    body = {"code": 503, "message": message, "class": class_} if class_ else {"message": message}
    httpx_mock.add_response(status_code=503, json=body, headers=headers, url=re.compile(r".*varray.*"))
    with caplog.at_level(logging.ERROR, logger="deker_server_adapters.base"):
        with pytest.raises(DekerClusterError, match=re.escape(message)) as info:
            getattr(server_varray_adapter, method)(varray, *args, **array_operation_kwargs(method))
    assert info.value.retry_after == retry_after
    # a read of the metadata falls over to the other nodes, as before; no node is asked twice
    nodes_asked = [str(r.url.netloc) for r in httpx_mock.get_requests() if "varray" in str(r.url)]
    assert len(nodes_asked) == len(set(nodes_asked))
    assert message in caplog.text


@pytest.mark.parametrize(("method", "args"), [*(held for held in HELD_METHODS if held[0] != "delete"), ("create", ())])
@pytest.mark.parametrize(("status", "answer", "error"), NOT_FOUND_ANSWERS)
def test_a_missing_varray_raises_the_not_exists_error_of_deker(
    method: str,
    args: tuple,
    status: int,
    answer: dict,
    error: type[Exception],
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
    request: pytest.FixtureRequest,
    mode: str,
):
    """A 404 naming the collection in its ``parameters`` is DekerCollectionNotExistsError, one naming only the VArray
    is DekerInstanceNotExistsError, both with the message of the server, as a VArray of a deleted collection and a
    missing VArray raise locally; any other answer is DekerServerError, as before. The deletion is not here: see
    ``test_a_second_deletion_is_not_an_error``."""
    if mode == CLUSTER_MODE and method in STATUS_CHECKING_METHODS:
        request.getfixturevalue("mocked_filestatus_check_unmoved")
    httpx_mock.add_response(status_code=status, url=re.compile(r".*varray.*"), **answer)
    with pytest.raises(error) as raised:
        getattr(server_varray_adapter, method)(varray, *args, **array_operation_kwargs(method))
    assert type(raised.value) is error
    assert raised.value.__context__ is None
    if error in NOT_EXISTING_ERRORS:
        assert str(raised.value).endswith(f": {NOT_FOUND_MESSAGE}")


@pytest.mark.parametrize(("status", "answer", "error"), NOT_FOUND_ANSWERS)
def test_a_second_deletion_is_not_an_error(
    status: int,
    answer: dict,
    error: type[Exception],
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
):
    """As locally, the deletion of a VArray deleted already, or of a VArray of a deleted collection, returns ``None``:
    a 404 naming the collection or the VArray in its ``parameters``; any other answer raises as before."""
    httpx_mock.add_response(status_code=status, url=re.compile(r".*varray.*"), **answer)
    if error in NOT_EXISTING_ERRORS:
        assert server_varray_adapter.delete(varray, **array_operation_kwargs("delete")) is None
        assert len(httpx_mock.get_requests(method="DELETE")) == 1
    else:
        with pytest.raises(error) as raised:
            server_varray_adapter.delete(varray, **array_operation_kwargs("delete"))
        assert type(raised.value) is error
        assert raised.value.__context__ is None


@pytest.mark.parametrize(
    ("method", "args", "doing"),
    [
        pytest.param("create", (), "Couldn't create the varray", id="create"),
        pytest.param("update_meta_custom_attributes", ({"foo": "bar"},), "Couldn't update attributes", id="attributes"),
    ],
)
@pytest.mark.parametrize(("status", "answer", "error", "dictionaries"), REFUSED_ANSWERS)
def test_a_refused_varray_raises_the_error_of_deker_the_server_names(
    method: str,
    args: tuple,
    doing: str,
    status: int,
    answer: dict,
    error: type[Exception],
    dictionaries: tuple[str, ...],
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
):
    """A 400 whose ``class`` is DekerArrayAlreadyExistsError or DekerAttributesError raises that error of deker with
    what the adapter was doing and the message of the server, as locally; DekerAttributesError names the dictionaries
    the ``parameters`` give. Any other answer is DekerServerError."""
    httpx_mock.add_response(status_code=status, url=re.compile(r".*varray.*"), **answer)
    with pytest.raises(error) as raised:
        getattr(server_varray_adapter, method)(varray, *args, **array_operation_kwargs(method))
    assert type(raised.value) is error
    assert raised.value.__context__ is None
    if error is DekerServerError:
        assert str(raised.value).startswith(f"{doing} \nResponse: status={status}, message=")
    else:
        assert str(raised.value) == f"{doing}: {REFUSED_MESSAGE}"
    if error is DekerAttributesError:
        assert raised.value.dictionaries == dictionaries
    if error is DekerArrayAlreadyExistsError:
        assert isinstance(raised.value, DekerValidationError)


def read_by(lookup: str, adapter: ServerVarrayAdapter, varray: VArray, collection: Collection, primary: dict) -> None:
    """Read the VArray the way the lookup says: its metadata, by its id, by its primary attributes, or its id only."""
    if lookup == "read-meta":
        adapter.read_meta(varray)
    elif lookup == "by-id":
        adapter.get_by_id("id", collection, adapter, None)
    elif lookup == "by-primary":
        adapter.get_by_primary_attributes(primary, collection.varray_schema, collection, adapter, None)
    else:
        adapter.get_id_by_primary_attributes(primary, collection.varray_schema)


@pytest.mark.parametrize(
    ("lookup", "doing"),
    [
        pytest.param("read-meta", "Couldn't fetch an array", id="read-meta"),
        pytest.param("by-id", "Couldn't fetch an array", id="by-id"),
        pytest.param("by-primary", "Couldn't fetch an array", id="by-primary"),
        pytest.param("id-by-primary", "Couldn't fetch array", id="id-by-primary"),
    ],
)
@pytest.mark.parametrize(("body", "shown"), BROKEN_OBJECTS_OF_SUCCESS)
def test_a_broken_body_of_a_found_varray_is_the_server_error(
    lookup: str,
    doing: str,
    body: bytes,
    shown: str,
    server_varray_adapter: ServerVarrayAdapter,
    httpx_mock: HTTPXMock,
    varray: VArray,
    varray_collection: Collection,
    varray_collection_with_primary_attributes: Collection,
    primary_attributes: dict,
):
    """A 200 whose body is not the JSON object of the VArray is DekerServerError with what the adapter was doing and
    the body, raised without a chained error; it was an error of the parser of Python."""
    httpx_mock.add_response(status_code=200, url=re.compile(r".*/by-(id|primary)/.*"), content=body)
    found_in = varray_collection if lookup in ("read-meta", "by-id") else varray_collection_with_primary_attributes
    with pytest.raises(DekerServerError) as raised:
        read_by(lookup, server_varray_adapter, varray, found_in, primary_attributes)
    assert type(raised.value) is DekerServerError
    assert raised.value.__context__ is None
    assert str(raised.value) == f"{doing}: {BROKEN_BODY_TEXT} \nResponse: status=200, message={shown}"


@pytest.mark.parametrize(("body", "shown"), BROKEN_LISTS_OF_SUCCESS)
def test_a_broken_list_of_the_varrays_is_the_server_error(
    body: bytes, shown: str, server_varray_adapter: ServerVarrayAdapter, httpx_mock: HTTPXMock
):
    """A 200 whose body is not the JSON list of the metadata is DekerServerError, raised without a chained error."""
    httpx_mock.add_response(status_code=200, url=re.compile(r".*/varrays$"), content=body)
    with pytest.raises(DekerServerError) as raised:
        list(server_varray_adapter)
    assert type(raised.value) is DekerServerError
    assert raised.value.__context__ is None
    assert (
        str(raised.value) == f"Couldn't get list of arrays: {BROKEN_BODY_TEXT} \nResponse: status=200, message={shown}"
    )


# The operations of the VArray adapter: the method, its arguments after the VArray, the status and the body of the
# answer of the server on success, and the setting of the client the timeout of the request defaults to.
TIMED_CALLS = [
    pytest.param("create", (), 201, b"", "write_lock_timeout", id="create"),
    pytest.param("delete", (), 200, b"", "write_lock_timeout", id="delete"),
    pytest.param("update_meta_custom_attributes", ({"foo": "bar"},), 200, b"", "write_lock_timeout", id="attributes"),
    pytest.param(
        "read_data", (np.index_exp[:],), 200, np.zeros(1, dtype=np.int64).tobytes(), "read_timeout", id="read"
    ),
    pytest.param("update", (np.index_exp[:], np.zeros(1, dtype=np.int64)), 200, b"", "write_lock_timeout", id="update"),
    pytest.param("clear", (np.index_exp[:],), 200, b"", "write_lock_timeout", id="clear"),
]
WRITE_CALLS = [param for param in TIMED_CALLS if param.id != "read"]


def expect_status_check(method: str, mode: str, request: pytest.FixtureRequest) -> None:
    """Mock the status check a data request of a rebalancing cluster makes first; the others make none."""
    if mode == CLUSTER_MODE and method in STATUS_CHECKING_METHODS:
        request.getfixturevalue("mocked_filestatus_check_unmoved")


@pytest.mark.parametrize(
    ("method", "args", "status", "body", "setting"), [param for param in TIMED_CALLS if param.id != "delete"]
)
@pytest.mark.parametrize(
    ("timeout", "parameter"),
    [pytest.param(30, "30", id="given"), pytest.param(Sentinel, None, id="not-given")],
)
def test_the_timeout_of_the_call_goes_to_the_server(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    timeout: int | SentinelType,
    parameter: str | None,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    ctx: CTX,
    mode: str,
    request: pytest.FixtureRequest,
):
    """A given timeout is the query parameter; the http client waits for it, or for the setting, and 7 s more."""
    expect_status_check(method, mode, request)
    httpx_mock.add_response(url=re.compile(r".*/varray.*"), status_code=status, content=body)

    getattr(server_varray_adapter, method)(varray, *args, **write_kwargs(method, timeout=timeout, token=DefaultToken()))

    [sent] = varray_requests(httpx_mock)
    assert sent.url.params.get("timeout") == parameter
    seconds = 37 if timeout == 30 else getattr(ctx.config, setting) + 7
    assert sent.extensions["timeout"] == httpx.Timeout(seconds).as_dict()


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), TIMED_CALLS)
@pytest.mark.parametrize(("kind", "error"), FIRED_TOKENS)
def test_a_fired_token_sends_nothing(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    kind: str,
    error: type[TokenCancelledError],
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
):
    sent = len(httpx_mock.get_requests())

    with pytest.raises(error) as info:
        getattr(server_varray_adapter, method)(
            varray, *args, **write_kwargs(method, timeout=Sentinel, token=fired_token(kind))
        )

    assert type(info.value) is error
    assert httpx_mock.get_requests()[sent:] == []


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), WRITE_CALLS)
def test_a_write_cancelled_once_sent_goes_to_its_end(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mode: str,
    request: pytest.FixtureRequest,
):
    """The start flag is closed before the request: the client going away during it cancels nothing."""
    expect_status_check(method, mode, request)
    scope = SimpleToken()
    httpx_mock.add_callback(partial(cancel_and_answer, scope, status, body), url=re.compile(r".*/varray.*"))
    with cancellation_scope(scope):
        token = write_token()

    getattr(server_varray_adapter, method)(varray, *args, **write_kwargs(method, timeout=Sentinel, token=token))

    assert scope.cancelled
    assert not token.cancelled
    assert len(varray_requests(httpx_mock)) == 1


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), WRITE_CALLS)
def test_a_write_cancelled_before_it_is_sent_sends_nothing(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
):
    scope = SimpleToken()
    with cancellation_scope(scope):
        token = write_token()
    scope.cancel()

    with pytest.raises(TokenCancelledError):
        getattr(server_varray_adapter, method)(varray, *args, **write_kwargs(method, timeout=Sentinel, token=token))

    assert varray_requests(httpx_mock) == []


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), TIMED_CALLS)
def test_a_gateway_timeout_is_the_timeout_error_of_deker(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mode: str,
    request: pytest.FixtureRequest,
):
    """A 504 of the server is the read timeout of the operation: DekerTimeoutError with the phrase of the server."""
    expect_status_check(method, mode, request)
    message = "Read timeout of 30 seconds is over"
    httpx_mock.add_response(url=re.compile(r".*/varray.*"), status_code=504, json={"code": 504, "message": message})

    with pytest.raises(DekerTimeoutError, match=message):
        getattr(server_varray_adapter, method)(varray, *args, **write_kwargs(method, timeout=30, token=DefaultToken()))


@pytest.fixture
def two_arrays_varray(collection_adapter: ServerCollectionAdapter, adapter_factory: AdaptersFactory) -> VArray:
    """A VArray of two Arrays of one cell each."""
    collection = Collection(
        name="pair",
        schema=VArraySchema(dimensions=[DimensionSchema(name="x", size=2)], dtype=np.int64, vgrid=(2,)),
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )
    return VArray(
        collection=collection,
        adapter=adapter_factory.get_varray_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        array_adapter=adapter_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes={},
        custom_attributes={},
        id_=str(uuid4()),
    )


@pytest.mark.parametrize(
    ("cancelled", "error", "read"),
    [
        pytest.param(True, DekerCancelledError, 1, id="cancelled-after-the-first-array"),
        pytest.param(False, None, 2, id="not-cancelled"),
    ],
)
def test_a_vsubset_read_stops_between_its_arrays(
    cancelled: bool,
    error: type[DekerCancelledError] | None,
    read: int,
    two_arrays_varray: VArray,
    httpx_mock: HTTPXMock,
    mode: str,
    request: pytest.FixtureRequest,
):
    """DEKER reads a VSubset Array by Array: the client going away during the first one sends no other request."""
    if mode == CLUSTER_MODE:
        request.getfixturevalue("mocked_filestatus_check_unmoved")
    scope = SimpleToken()
    cell = np.array([7], dtype=np.int64).tobytes()
    httpx_mock.add_response(url=re.compile(r".*/array/by-primary/.*"), json={"id": str(uuid4())})
    if cancelled:
        httpx_mock.add_callback(partial(cancel_and_answer, scope, 200, cell), url=re.compile(r".*/subset/.*"))
    else:
        httpx_mock.add_response(url=re.compile(r".*/subset/.*"), content=cell)

    with cancellation_scope(scope):
        if error:
            with pytest.raises(error) as info:
                two_arrays_varray[:].read()
            assert type(info.value) is error
        else:
            assert np.array_equal(two_arrays_varray[:].read(), [7, 7])

    assert len(httpx_mock.get_requests(url=re.compile(r".*/array/by-primary/.*"))) == read
    assert len(httpx_mock.get_requests(url=re.compile(r".*/subset/.*"))) == read


def typed_varray_collection(
    dtype: type, adapter_factory: AdaptersFactory, collection_adapter: ServerCollectionAdapter
) -> Collection:
    """A collection of VArrays with the primary attribute ``p`` and the custom attribute ``c`` of the type.

    :param dtype: the type of both attributes
    :param adapter_factory: the factory of the adapters of the test
    :param collection_adapter: the collection adapter of the test
    :returns: the collection
    """
    schema = VArraySchema(
        dimensions=[DimensionSchema(name="x", size=1)],
        attributes=[
            AttributeSchema(name="p", dtype=dtype, primary=True),
            AttributeSchema(name="c", dtype=dtype, primary=False),
        ],
        dtype=int,
        vgrid=(1,),
    )
    return Collection(
        name="test",
        schema=schema,
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.mark.parametrize(("dtype", "value", "sent", "path", "back"), ATTRIBUTE_TYPES)
def test_the_attributes_of_a_varray_go_both_ways_as_deker_serializes_them(
    dtype: type,
    value: Any,
    sent: Any,
    path: str,
    back: Any,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    adapter_factory: AdaptersFactory,
    collection_adapter: ServerCollectionAdapter,
):
    """A VArray is created, updated and looked up with its attributes in the serialized form of DEKER, and read back
    as the types of the schema."""
    collection = typed_varray_collection(dtype, adapter_factory, collection_adapter)
    varray = VArray(
        collection=collection,
        adapter=server_varray_adapter,
        array_adapter=adapter_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes={"p": value},
        custom_attributes={"c": value},
    )
    meta = {"id": varray.id, "primary_attributes": {"p": sent}, "custom_attributes": {"c": sent}}
    httpx_mock.add_response(url=re.compile(r".*/varrays$"), status_code=201, json={"id": varray.id})
    httpx_mock.add_response(url=re.compile(r".*/varray/by-id/[^/]*$"), method="PUT")
    httpx_mock.add_response(url=re.compile(r".*/varray/by-primary/.*"), json=meta)

    server_varray_adapter.create(varray, timeout=Sentinel, token=DefaultToken())
    server_varray_adapter.update_meta_custom_attributes(varray, {"c": value}, timeout=Sentinel, token=DefaultToken())
    found = server_varray_adapter.get_by_primary_attributes(
        {"p": value},
        collection.varray_schema,
        collection,
        adapter_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        server_varray_adapter,
    )

    (created,) = httpx_mock.get_requests(method="POST")
    (updated,) = httpx_mock.get_requests(method="PUT")
    assert json.loads(created.content) == {
        "primary_attributes": {"p": sent},
        "custom_attributes": {"c": sent},
        "id_": varray.id,
    }
    assert json.loads(updated.content) == {"custom_attributes": {"c": sent}}
    assert unquote(httpx_mock.get_requests()[-1].url.path).endswith(f"/varray/by-primary/{path}")
    assert found.id == varray.id
    assert found.primary_attributes == {"p": back}
    assert found.custom_attributes == {"c": back}
    assert type(found.primary_attributes["p"]) is type(back)
    assert type(found.custom_attributes["c"]) is type(back)


@pytest.mark.parametrize("operation", ["read", "clear"])
@pytest.mark.parametrize(
    ("parameters", "error"),
    [
        pytest.param(["collection_name"], DekerCollectionNotExistsError, id="deleted-collection"),
        pytest.param(["primary_attributes", "collection_name"], DekerCollectionNotExistsError, id="deleted-both"),
        pytest.param(["primary_attributes"], None, id="live-collection-no-array"),
    ],
)
def test_a_part_of_a_varray_of_a_deleted_collection_raises_the_collection_error_of_deker(
    operation: str,
    parameters: list[str],
    error: type[DekerCollectionNotExistsError] | None,
    two_arrays_varray: VArray,
    httpx_mock: HTTPXMock,
):
    """The lookup of the Arrays of a VArray of a deleted collection answers 404 naming the collection: a read and a
    clearing of its part raise DekerCollectionNotExistsError, as DEKER promises; before, the read gave the fill value
    and the clearing did nothing. In a live collection a missing Array is still the fill value and nothing to clear,
    the accepted limitation of a deleted VArray (README, Known limitations)."""
    message = "Collection pair not found"
    httpx_mock.add_response(
        url=re.compile(r".*/array/by-primary/.*"),
        status_code=404,
        json={"code": 404, "message": message, "parameters": parameters},
    )
    part = two_arrays_varray[:]
    if error:
        with pytest.raises(error) as raised:
            getattr(part, operation)()
        assert type(raised.value) is error
        assert str(raised.value) == f"Couldn't fetch array: {message}"
    elif operation == "read":
        assert np.array_equal(part.read(), np.full(2, two_arrays_varray.fill_value))
    else:
        assert part.clear() is None
    assert [r for r in httpx_mock.get_requests() if "/subset/" in r.url.path or r.method != "GET"] == []


class AnswerInTurn:
    """Answer the requests with the responses given, one after the other, the last one ever after."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.responses = list(responses)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]


def unavailable(seconds: str) -> httpx.Response:
    """The answer of a server that cannot take the request now.

    :param seconds: its Retry-After
    :returns: the answer
    """
    body = {"code": 503, "message": "Cluster is rebalancing, try again later", "class": "ClusterRebalancingError"}
    return httpx.Response(503, json=body, headers={"Retry-After": seconds})


@pytest.mark.parametrize(
    ("answers", "failed", "classes", "seconds"),
    [
        pytest.param(
            (unavailable("10"), unavailable("5")), 2, ["DekerClusterError", "DekerClusterError"], 10, id="503-and-503"
        ),
        pytest.param((unavailable("10"), httpx.Response(200)), 1, ["DekerClusterError"], 10, id="503-and-200"),
        pytest.param(
            (unavailable("10"), httpx.Response(500, json={"message": "failed"})),
            2,
            ["DekerClusterError", "DekerServerError"],
            None,
            id="503-and-500",
        ),
    ],
)
def test_retry_after_of_a_vsubset_write_refused_by_the_server(
    two_arrays_varray: VArray,
    httpx_mock: HTTPXMock,
    mock_status: None,
    answers: tuple,
    failed: int,
    classes: list[str],
    seconds: int | None,
):
    """A VArray write goes Array by Array: the refusals of the server come inside the group of DEKER, and
    ``retry_after`` gives the longest wait when every failed Array was refused, ``None`` otherwise."""
    httpx_mock.add_response(url=re.compile(r".*/array/by-primary/.*"), json={"id": str(uuid4())})
    httpx_mock.add_callback(AnswerInTurn(*answers), url=re.compile(r".*/subset/.*"), method="PUT")
    subset = two_arrays_varray[:]
    with pytest.raises(DekerVSubsetError) as info:
        subset.update(np.array([1, 2], dtype=np.int64))
    group = info.value
    assert type(group) is DekerVSubsetError
    assert group.message == f"{subset!s} is written partly: {failed} of 2 Arrays failed, the others are written"
    assert sorted(type(error).__name__ for error in group.errors) == classes
    assert retry_after(group) == seconds


# The leader of the cluster of the tests is localhost:8000, the other node of the RAFT localhost:8012; a single server
# is localhost:8000 too. The operations of a VArray sent to the leader: its creation, its custom attributes, its
# deletion.
LEADER_CALLS = [param for param in TIMED_CALLS if param.id in ("create", "attributes", "delete")]
NEW_LEADER_ID = "8381202B-8C95-487A-B9B5-0B5270568040"
GATEWAY_PAGE = b"<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>"
LEADER_VARRAY_ROUTES = re.compile(r"http://localhost:8000/v1/collection/test/varray.*")


def ping_requests(httpx_mock: HTTPXMock) -> list[str]:
    """The urls of the pings sent, the ping of the factory too."""
    return [str(request.url) for request in httpx_mock.get_requests() if request.url.path == "/v1/ping"]


def answered_by_the_new_leader(httpx_mock: HTTPXMock, mocked_ping: dict) -> None:
    """Mock the ping of the other node of the RAFT: it names itself the leader; a single server and a cancelled
    operation ping nothing."""
    httpx_mock.add_response(
        method="GET",
        url="http://localhost:8012/v1/ping",
        json={**mocked_ping, "leader_id": NEW_LEADER_ID},
        is_optional=True,
    )


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), LEADER_CALLS)
def test_a_502_of_the_leader_is_a_refusal_for_the_moment_in_a_cluster_only(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mode: str,
    mocked_ping: dict,
):
    """The gateway of the leader answers 502 when its RAFT instance is down. In a cluster the request did not reach the
    RAFT: the client takes the new leader and raises DekerClusterError with retry_after, and the repeated call goes to
    the new leader; a single server answers DekerServerError, as before, and pings nothing."""
    client = server_varray_adapter.client
    pings = ping_requests(httpx_mock)
    httpx_mock.add_response(url=LEADER_VARRAY_ROUTES, status_code=502, content=GATEWAY_PAGE)
    answered_by_the_new_leader(httpx_mock, mocked_ping)
    httpx_mock.add_response(
        url=re.compile(r"http://localhost:8012/v1/collection/test/varray.*"),
        status_code=status,
        content=body,
        is_optional=True,  # a single server has no leader to move to
    )
    kwargs = write_kwargs(method, timeout=Sentinel, token=DefaultToken())

    with pytest.raises(DekerServerError) as raised:
        getattr(server_varray_adapter, method)(varray, *args, **kwargs)

    if mode == CLUSTER_MODE:
        assert type(raised.value) is DekerClusterError
        assert retry_after(raised.value) == LEADER_LOST_RETRY_AFTER
        assert str(client.base_url) == "http://localhost:8012"
        assert ping_requests(httpx_mock) == [*pings, "http://localhost:8012/v1/ping"]
        getattr(server_varray_adapter, method)(varray, *args, **kwargs)
        assert [request.url.port for request in varray_requests(httpx_mock)] == [8000, 8012]
    else:
        assert type(raised.value) is DekerServerError
        assert retry_after(raised.value) is None
        assert "status=502" in str(raised.value)
        assert str(client.base_url) == "http://localhost:8000"
        assert ping_requests(httpx_mock) == pings


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), LEADER_CALLS)
def test_a_504_of_the_leader_stays_the_timeout_error_and_the_new_leader_is_taken_in_a_cluster(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mode: str,
    mocked_ping: dict,
):
    """A 504 of the leader may come after the change was applied: it stays DekerTimeoutError, which is not repeated as
    it is; in a cluster the client takes the new leader all the same, for the next operation."""
    client = server_varray_adapter.client
    pings = ping_requests(httpx_mock)
    httpx_mock.add_response(url=LEADER_VARRAY_ROUTES, status_code=504, json={"code": 504, "message": "Gateway Timeout"})
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    with pytest.raises(DekerTimeoutError) as raised:
        getattr(server_varray_adapter, method)(
            varray, *args, **write_kwargs(method, timeout=Sentinel, token=DefaultToken())
        )

    assert retry_after(raised.value) is None
    if mode == CLUSTER_MODE:
        assert str(client.base_url) == "http://localhost:8012"
        assert ping_requests(httpx_mock) == [*pings, "http://localhost:8012/v1/ping"]
    else:
        assert str(client.base_url) == "http://localhost:8000"
        assert ping_requests(httpx_mock) == pings


@pytest.mark.parametrize(("method", "args", "status", "body", "setting"), LEADER_CALLS)
def test_the_token_of_a_varray_operation_is_checked_before_the_ping_for_the_leader(
    method: str,
    args: tuple,
    status: int,
    body: bytes,
    setting: str,
    varray: VArray,
    httpx_mock: HTTPXMock,
    server_varray_adapter: ServerVarrayAdapter,
    mode: str,
    mocked_ping: dict,
):
    """The token of the operation reaches the http client: cancelled while the leader was asked, it stops the
    operation before the ping in a cluster; a single server pings nothing and answers DekerServerError."""
    token = SimpleToken()
    pings = ping_requests(httpx_mock)
    httpx_mock.add_callback(partial(cancel_and_answer, token, 502, GATEWAY_PAGE), url=LEADER_VARRAY_ROUTES)
    answered_by_the_new_leader(httpx_mock, mocked_ping)

    expected = TokenCancelledError if mode == CLUSTER_MODE else DekerServerError
    with pytest.raises(expected):
        getattr(server_varray_adapter, method)(varray, *args, **write_kwargs(method, timeout=Sentinel, token=token))

    assert token.cancelled
    assert ping_requests(httpx_mock) == pings
    assert str(server_varray_adapter.client.base_url) == "http://localhost:8000"
