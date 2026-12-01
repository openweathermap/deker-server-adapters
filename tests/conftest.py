import re
import string

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from uuid import uuid4

import httpx
import numpy as np
import pytest

from cantok import AbstractToken, DefaultToken, SimpleToken, TimeoutToken
from deker import ArraySchema, AttributeSchema, DimensionSchema, TimeDimensionSchema, VArraySchema
from deker.arrays import Array, VArray
from deker.collection import Collection
from deker.config import DekerConfig
from deker.ctx import CTX
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerAttributesError,
    DekerCollectionNotExistsError,
    DekerInstanceNotExistsError,
)
from deker.uri import Uri
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter
from deker_tools.cancel import TokenCancelledError, TokenTimeoutError
from deker_tools.typings import Sentinel, SentinelType
from pytest_httpx import HTTPXMock

from deker_server_adapters.array_adapter import ServerArrayAdapter
from deker_server_adapters.cluster_config import apply_config
from deker_server_adapters.collection_adapter import ServerCollectionAdapter
from deker_server_adapters.consts import LAST_MODIFIED_HEADER, NORMAL_STATUS, REBALANCING_STATUS
from deker_server_adapters.errors import DekerServerError
from deker_server_adapters.factory import AdaptersFactory
from deker_server_adapters.httpx_client import HttpxClient
from deker_server_adapters.utils.version import get_api_version
from deker_server_adapters.varray_adapter import ServerVarrayAdapter

CLUSTER_MODE = "cluster"
SINGLE_MODE = "single"
# the adapter methods that take no timeout and no token: they neither change nor read the data
UNTIMED_METHODS = frozenset({"read_meta", "read", "is_deleted"})


def operation_kwargs(method: str) -> dict:
    """Keyword arguments of a collection adapter method called outside any operation: no timeout, a token never
    cancelled; the deletion and the clearing take no timeout and empty the trash before they return.
    """
    if method in UNTIMED_METHODS:
        return {}
    if method in ("delete", "clear"):
        return {"background": False, "_empty_trash": True, "token": DefaultToken()}
    return {"timeout": Sentinel, "token": DefaultToken()}


def write_kwargs(method: str, *, timeout: int | SentinelType, token: AbstractToken) -> dict:
    """Keyword arguments of a method of an Array or a VArray adapter: its deletion takes no timeout.

    :param method: the method
    :param timeout: the timeout of the call, for every method but the deletion
    :param token: the token of the call
    :returns: the keyword arguments; the deletion and the clearing empty the trash before they return
    """
    if method == "delete":
        return {"background": False, "_empty_trash": True, "token": token}
    if method == "clear":
        return {"timeout": timeout, "background": False, "_empty_trash": True, "token": token}
    return {"timeout": timeout, "token": token}


def array_operation_kwargs(method: str) -> dict:
    """Keyword arguments of a method of an Array or a VArray adapter called outside any operation.

    :param method: the method
    :returns: no timeout, a token never cancelled; nothing for a method that takes neither
    """
    if method in UNTIMED_METHODS:
        return {}
    return write_kwargs(method, timeout=Sentinel, token=DefaultToken())


# the kinds of the tokens fired before a call and the errors of deker-tools they raise
FIRED_TOKENS = [
    pytest.param("cancelled", TokenCancelledError, id="cancelled"),
    pytest.param("timed-out", TokenTimeoutError, id="timed-out"),
]
# the http timeout of a deletion, of the clearing of a collection and of the emptying of the trash, by the background
# of the request: with it the server answers after the moves, so the client waits write_lock_timeout of the context
# (1 s) and 7 s more (NETWORK_TIMEOUT_MARGIN); without it the server answers after the removal of its trash, which no
# setting bounds, so the request goes without a timeout
DELETION_TIMEOUTS = [
    pytest.param(True, httpx.Timeout(8).as_dict(), id="background-waits-the-lock-and-7-s"),
    pytest.param(False, httpx.Timeout(None).as_dict(), id="foreground-waits-without-a-limit"),
]
# timeouts the http client may be built with (httpx_conf of the client): none of them reaches a deletion
CLIENT_TIMEOUTS = [
    pytest.param(httpx.Timeout(5), id="client-5-s"),
    pytest.param(httpx.Timeout(2), id="client-2-s"),
    pytest.param(httpx.Timeout(60), id="client-60-s"),
    pytest.param(httpx.Timeout(None), id="client-without-a-limit"),
]
# Writes of a region of an Array or a VArray whose bytes are exactly the body of a clearing, ``[]``: the two bytes
# 0x5B 0x5D. Two cells of uint8 or int8 with 91 and 93, or one cell of int16 or uint16 with 23899 (little-endian), give
# these bytes. A server that told a clearing by the body alone, whatever its content type, filled such a region with
# the fill value instead of writing it and answered 200: the data was lost silently. The client tells them apart by
# the content type: a write is always ``application/octet-stream``, a clearing is ``application/json``. The last two
# cases are ordinary writes, whose bytes are not ``[]``: the write is sent the same way.
CLEARING_LOOKALIKE_WRITES = [
    pytest.param(np.uint8, [91, 93], True, id="uint8-91-93"),
    pytest.param(np.int8, [91, 93], True, id="int8-91-93"),
    pytest.param(np.int16, [23899], True, id="int16-23899"),
    pytest.param(np.uint16, [23899], True, id="uint16-23899"),
    pytest.param(np.uint8, [93, 91], False, id="uint8-93-91-ordinary"),
    pytest.param(np.int16, [7], False, id="int16-7-ordinary"),
]
# The types of the attributes of an Array or a VArray (the dtype of the schema), a value of each, the value the client
# sends in the JSON of a creation and of an update of the custom attributes (the serialization of DEKER, as in the
# metadata on the disk: a complex number as its string, a NumPy number as a Python one, a datetime as its ISO string, a
# tuple as a list), the text of the value in the path of a lookup by the primary attributes (the value as DEKER reads it
# back, as the server keeps it after it reads the JSON) and the value the client reads back from the same JSON in an
# answer of the server. The types before complex and NumPy numbers (int, float, str, datetime, tuples) are sent as
# before.
ATTRIBUTE_TYPES = [
    pytest.param(complex, 1 + 2j, "(1+2j)", "(1+2j)", 1 + 2j, id="complex"),
    pytest.param(
        np.complex128, np.complex128(1 + 2j), "(1+2j)", "(1+2j)", np.complex128(1 + 2j), id="numpy-complex128"
    ),
    pytest.param(np.float32, np.float32(0.1), float(np.float32(0.1)), "0.1", np.float32(0.1), id="numpy-float32"),
    pytest.param(np.int64, np.int64(3), 3, "3", np.int64(3), id="numpy-int64"),
    pytest.param(int, 5, 5, "5", 5, id="int"),
    pytest.param(float, 1.5, 1.5, "1.5", 1.5, id="float"),
    pytest.param(str, "x", "x", "x", "x", id="str"),
    pytest.param(
        datetime,
        datetime(2024, 5, 6, 7, 8, tzinfo=timezone.utc),
        "2024-05-06T07:08:00+00:00",
        "2024-05-06T07:08:00+00:00",
        datetime(2024, 5, 6, 7, 8, tzinfo=timezone.utc),
        id="datetime",
    ),
    pytest.param(tuple, ((1, 2), "a"), [[1, 2], "a"], "((1, 2), 'a')", ((1, 2), "a"), id="nested-tuple"),
    pytest.param(
        tuple,
        (np.float32(0.1), 1 + 2j),
        [float(np.float32(0.1)), "(1+2j)"],
        f"({float(np.float32(0.1))}, (1+2j))",
        (float(np.float32(0.1)), 1 + 2j),
        id="tuple-of-numpy-and-complex",
    ),
]
# values of an answer of the server that do not fit the type of the attribute: the client refuses the metadata
BROKEN_ATTRIBUTE_VALUES = [
    pytest.param(complex, "a+bj", id="complex"),
    pytest.param(np.complex128, "a+bj", id="numpy-complex128"),
    pytest.param(np.float32, "x", id="numpy-float32"),
    pytest.param(np.int64, "x", id="numpy-int64"),
    pytest.param(int, "x", id="int"),
]
# the message of the server in the answers 404 below
NOT_FOUND_MESSAGE = "Array 0f8e is not found"
# answers of the server to a request of an Array or a VArray and the error each one raises: a 404 naming
# "collection_name" in its "parameters" means the collection does not exist, whatever else it names; a 404 naming
# "array_id" (the routes by id) or "primary_attributes" (the routes by primary attributes) means the Array or the
# VArray does not exist; any other answer and any body that is not such JSON is DekerServerError
NOT_FOUND_ANSWERS = [
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["array_id"]}},
        DekerInstanceNotExistsError,
        id="404-array-id",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["primary_attributes"]}},
        DekerInstanceNotExistsError,
        id="404-primary-attributes",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["collection_name", "array_id"]}},
        DekerCollectionNotExistsError,
        id="404-collection-name-and-array-id",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["primary_attributes", "collection_name"]}},
        DekerCollectionNotExistsError,
        id="404-primary-attributes-and-collection-name",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["collection_name"]}},
        DekerCollectionNotExistsError,
        id="404-collection-name",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": NOT_FOUND_MESSAGE, "parameters": ["collection_name"]}},
        DekerServerError,
        id="400-collection-name",
    ),
    pytest.param(404, {"json": {"code": 404, "message": NOT_FOUND_MESSAGE}}, DekerServerError, id="404-no-parameters"),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": []}},
        DekerServerError,
        id="404-empty-parameters",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": ["username"]}},
        DekerServerError,
        id="404-other-parameter",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": "array_id"}},
        DekerServerError,
        id="404-parameters-not-a-list",
    ),
    pytest.param(
        404,
        {"json": {"code": 404, "message": NOT_FOUND_MESSAGE, "parameters": [{"array_id": "0f8e"}]}},
        DekerServerError,
        id="404-parameters-not-names",
    ),
    pytest.param(404, {"json": ["array_id"]}, DekerServerError, id="404-body-a-json-list"),
    pytest.param(404, {"text": "array_id is not found"}, DekerServerError, id="404-body-not-json"),
    pytest.param(404, {"content": b"\x80array_id is not found"}, DekerServerError, id="404-body-not-utf-8"),
    pytest.param(404, {"content": b""}, DekerServerError, id="404-body-empty"),
    pytest.param(
        400,
        {"json": {"code": 400, "message": NOT_FOUND_MESSAGE, "parameters": ["array_id"]}},
        DekerServerError,
        id="400-array-id",
    ),
    pytest.param(
        500,
        {"json": {"code": 500, "message": NOT_FOUND_MESSAGE, "parameters": ["primary_attributes"]}},
        DekerServerError,
        id="500-primary-attributes",
    ),
]
# the answers 404 of the list above
NOT_FOUND_ANSWERS_404 = [param for param in NOT_FOUND_ANSWERS if param.values[0] == 404]
# bodies of an error answer of the server: the body, the text the deker error of 409, 423 and 504 carries (the
# "message" of the JSON, or the whole body as text, a byte that is not UTF-8 replaced with U+FFFD), and what
# DekerServerError shows after "message=" (the JSON, or the first bytes of the body as bytes)
ERROR_BODIES = [
    pytest.param(
        b'{"code": 0, "message": "Array is held"}',
        "Array is held",
        "{'code': 0, 'message': 'Array is held'}",
        id="json-message",
    ),
    pytest.param(b'{"code": 0}', '{"code": 0}', "{'code': 0}", id="json-no-message"),
    pytest.param(b"held by a proxy", "held by a proxy", "b'held by a proxy'", id="not-json"),
    pytest.param(b"\x80held by a proxy", "\ufffdheld by a proxy", "b'\\x80held by a proxy'", id="not-utf-8"),
    pytest.param(b"", "", "b''", id="empty"),
]
# the message of the server in the answers 400 below
REFUSED_MESSAGE = "Array with primary attributes {'p': 1} already exists in collection test"
# answers of the server to a creation of an Array or a VArray and to an update of its custom attributes, the error each
# one raises and the names of the dictionaries DekerAttributesError carries: only a 400 is read, and only by the
# "class" of its JSON body, never by its text; "DekerArrayAlreadyExistsError" is that error, "DekerAttributesError" is
# that error with the names of "primary_attributes" and "custom_attributes" its "parameters" give, in this order; any
# other answer is DekerServerError
REFUSED_ANSWERS = [
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": "DekerArrayAlreadyExistsError"}},
        DekerArrayAlreadyExistsError,
        (),
        id="400-already-exists",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerArrayAlreadyExistsError",
                "parameters": ["primary_attributes"],
            }
        },
        DekerArrayAlreadyExistsError,
        (),
        id="400-already-exists-with-parameters",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": ["primary_attributes"],
            }
        },
        DekerAttributesError,
        ("primary_attributes",),
        id="400-attributes-primary",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": ["custom_attributes"],
            }
        },
        DekerAttributesError,
        ("custom_attributes",),
        id="400-attributes-custom",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": ["custom_attributes", "primary_attributes"],
            }
        },
        DekerAttributesError,
        ("primary_attributes", "custom_attributes"),
        id="400-attributes-both-primary-first",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": ["id_", "custom_attributes", 5, None, {"primary_attributes": 1}, "custom_attributes"],
            }
        },
        DekerAttributesError,
        ("custom_attributes",),
        id="400-attributes-only-the-two-names",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": "DekerAttributesError"}},
        DekerAttributesError,
        (),
        id="400-attributes-without-parameters",
    ),
    pytest.param(
        400,
        {
            "json": {
                "code": 400,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": "primary_attributes",
            }
        },
        DekerAttributesError,
        (),
        id="400-attributes-parameters-not-a-list",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": "DekerValidationError"}},
        DekerServerError,
        (),
        id="400-other-class",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": "dekerarrayalreadyexistserror"}},
        DekerServerError,
        (),
        id="400-class-in-other-case",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": ["DekerArrayAlreadyExistsError"]}},
        DekerServerError,
        (),
        id="400-class-not-a-string",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "class": None}},
        DekerServerError,
        (),
        id="400-class-null",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE}},
        DekerServerError,
        (),
        id="400-no-class-the-text-says-already-exists",
    ),
    pytest.param(
        400,
        {"json": {"code": 400, "message": REFUSED_MESSAGE, "parameters": ["primary_attributes"]}},
        DekerServerError,
        (),
        id="400-no-class-the-parameters-name-the-attributes",
    ),
    pytest.param(400, {"json": ["DekerArrayAlreadyExistsError"]}, DekerServerError, (), id="400-body-a-json-list"),
    pytest.param(
        400, {"text": '"class": "DekerArrayAlreadyExistsError"'}, DekerServerError, (), id="400-body-not-json"
    ),
    pytest.param(
        400,
        {"content": b'\x80{"class": "DekerArrayAlreadyExistsError"}'},
        DekerServerError,
        (),
        id="400-body-not-utf-8",
    ),
    pytest.param(400, {"content": b""}, DekerServerError, (), id="400-body-empty"),
    pytest.param(
        500,
        {"json": {"code": 500, "message": REFUSED_MESSAGE, "class": "DekerArrayAlreadyExistsError"}},
        DekerServerError,
        (),
        id="500-already-exists",
    ),
    pytest.param(
        422,
        {
            "json": {
                "code": 422,
                "message": REFUSED_MESSAGE,
                "class": "DekerAttributesError",
                "parameters": ["primary_attributes"],
            }
        },
        DekerServerError,
        (),
        id="422-attributes",
    ),
]
# bodies of an answer 200 the client cannot read, by what the client expects: a JSON object or a JSON list; the body
# and what DekerServerError shows after "message=" (the JSON, or the first bytes of the body as bytes)
BROKEN_BODIES_OF_SUCCESS = [
    pytest.param(b"m", "b'm'", id="not-json"),
    pytest.param(b"\x80m", "b'\\x80m'", id="not-utf-8"),
    pytest.param(b"", "b''", id="empty"),
    pytest.param(b"null", "None", id="json-null"),
    pytest.param(b'"m"', "m", id="a-json-string"),
]
BROKEN_OBJECTS_OF_SUCCESS = [*BROKEN_BODIES_OF_SUCCESS, pytest.param(b'["m"]', "['m']", id="a-json-list")]
BROKEN_LISTS_OF_SUCCESS = [*BROKEN_BODIES_OF_SUCCESS, pytest.param(b'{"m": 1}', "{'m': 1}", id="a-json-object")]
# what the client says of such a body, after what it was doing
BROKEN_BODY_TEXT = "the body of the response is not the expected JSON"


def fired_token(kind: str) -> AbstractToken:
    """Build a token fired before the call: cancelled from outside, or with its time over."""
    if kind == "timed-out":
        return TimeoutToken(0)
    token = SimpleToken()
    token.cancel()
    return token


def cancel_and_answer(scope: SimpleToken, status: int, body: bytes, request: httpx.Request) -> httpx.Response:
    """Cancel the scope while the server holds the request and answer it: the client went away during the request."""
    scope.cancel()
    return httpx.Response(status, content=body)


pytest_plugins = ["tests.plugins.cluster"]


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    # keep pytest-httpx<0.31 semantics: responses are reusable, unmatched requests just time out (cluster failover)
    for item in items:
        item.add_marker(
            pytest.mark.httpx_mock(can_send_already_matched_responses=True, assert_all_requests_were_expected=False)
        )


@pytest.fixture(params=[SINGLE_MODE, CLUSTER_MODE])
def mode(request) -> str:
    return request.param


@pytest.fixture(params=[REBALANCING_STATUS, NORMAL_STATUS])
def status(request) -> str:
    return request.param


@pytest.fixture
def base_uri(mode, base_cluster_uri):
    if mode == SINGLE_MODE:
        return Uri.create("http://localhost:8000")

    return base_cluster_uri


@pytest.fixture
def collection_path(base_uri: Uri, collection: Collection) -> Uri:
    return base_uri / f"{get_api_version()}/collection/{collection.name}"


@pytest.fixture
def ctx(mode, base_uri: Uri, nodes: list[dict], mocked_ping: dict) -> CTX:
    ctx = CTX(
        uri=base_uri,
        config=DekerConfig(
            uri=str(base_uri.raw_url),
            workers=1,
            read_timeout=3,
            write_lock_timeout=1,
            write_lock_check_interval=1,
            memory_limit=40000,
        ),
        storage_adapter=HDF5StorageAdapter,  # Just for CTX
        executor=ThreadPoolExecutor(max_workers=1),
    )
    with HttpxClient(base_url=base_uri.raw_url) as client:
        client.ctx = ctx
        ctx.extra["httpx_client"] = client

        if mode == CLUSTER_MODE:
            apply_config(mocked_ping, ctx)
        yield ctx


@pytest.fixture
def mock_ping(mode: str, httpx_mock: HTTPXMock, mocked_ping: dict):
    if mode == CLUSTER_MODE:
        httpx_mock.add_response(
            method="GET", url=re.compile(r".*\/v1\/ping.*"), json=mocked_ping, headers={LAST_MODIFIED_HEADER: "foo"}
        )
    else:
        httpx_mock.add_response(method="GET", url=re.compile(r".*\/v1\/ping.*"), status_code=200)


@pytest.fixture
def adapter_factory(mode: str, ctx: CTX, base_uri: Uri, mock_ping) -> AdaptersFactory:
    return AdaptersFactory(ctx, uri=base_uri)


@pytest.fixture
def server_array_adapter(collection_path: Uri, ctx: CTX, adapter_factory) -> ServerArrayAdapter:
    return ServerArrayAdapter(
        collection_path,
        ctx,
        ThreadPoolExecutor(max_workers=1),
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def server_varray_adapter(collection_path: Uri, ctx: CTX, adapter_factory) -> ServerVarrayAdapter:
    return ServerVarrayAdapter(
        collection_path,
        ctx,
        ThreadPoolExecutor(max_workers=1),
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def collection_adapter(ctx: CTX) -> ServerCollectionAdapter:
    return ServerCollectionAdapter(ctx)


@pytest.fixture
def collection(adapter_factory: AdaptersFactory, collection_adapter: ServerCollectionAdapter) -> Collection:
    array_schema = ArraySchema(dimensions=[DimensionSchema(name="x", size=1)], dtype=int)
    return Collection(
        name="test",
        schema=array_schema,
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def collection_with_primary_attributes(
    adapter_factory: AdaptersFactory, collection_adapter: ServerCollectionAdapter
) -> Collection:
    array_schema = ArraySchema(
        dimensions=[DimensionSchema(name="x", size=1)],
        attributes=[
            AttributeSchema(name="foo", dtype=str, primary=True),
            AttributeSchema(name="bar", dtype=str, primary=True),
        ],
        dtype=int,
    )
    return Collection(
        name="test",
        schema=array_schema,
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def varray_collection(collection_adapter: ServerCollectionAdapter, adapter_factory: AdaptersFactory) -> Collection:
    varray_schema = VArraySchema(dimensions=[DimensionSchema(name="x", size=1)], dtype=int, vgrid=(1,))
    return Collection(
        name="test",
        schema=varray_schema,
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def varray_collection_with_primary_attributes(
    collection_adapter: ServerCollectionAdapter, adapter_factory: AdaptersFactory
) -> Collection:
    varray_schema = VArraySchema(
        dimensions=[DimensionSchema(name="x", size=1)],
        dtype=int,
        vgrid=(1,),
        attributes=[
            AttributeSchema(name="foo", dtype=str, primary=True),
            AttributeSchema(name="bar", dtype=str, primary=True),
        ],
    )
    return Collection(
        name="test",
        schema=varray_schema,
        adapter=collection_adapter,
        factory=adapter_factory,
        storage_adapter=HDF5StorageAdapter,
    )


@pytest.fixture
def primary_attributes() -> dict:
    return {"foo": "bar", "bar": "baz"}


@pytest.fixture
def array(collection: Collection, server_array_adapter: ServerArrayAdapter) -> Array:
    return Array(collection, server_array_adapter)


@pytest.fixture
def array_with_attributes(
    collection_with_primary_attributes: Collection, server_array_adapter: ServerArrayAdapter, primary_attributes: dict
) -> Array:
    return Array(collection_with_primary_attributes, server_array_adapter, primary_attributes=primary_attributes)


@pytest.fixture
def varray(varray_collection: Collection, adapter_factory: AdaptersFactory) -> VArray:
    """Returns an instance of VArray."""
    return VArray(
        collection=varray_collection,
        adapter=adapter_factory.get_varray_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter),
        array_adapter=adapter_factory.get_array_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes={},
        custom_attributes={},
        id_=str(uuid4()),
    )


# The arrays of the bounds tests: 10x10x10 with a plain axis, a labelled axis and a time axis, as on the server.
# The bounds do not depend on the mode of the client nor on the status of the cluster, and the tests are many
# (every index expression of DEKER), so the context, the factory and the arrays are built once per module
# on a single server that answers nothing: the tests mock the responses they need.
BOUNDS_START = datetime.fromtimestamp(1663200000, tz=timezone.utc)
BOUNDS_DIMENSIONS = [
    DimensionSchema(name="x", size=10),
    DimensionSchema(name="layers", size=10, labels=list(string.ascii_lowercase)[:10]),
    TimeDimensionSchema(name="forecast_dt", size=10, start_value=BOUNDS_START, step=timedelta(days=3)),
]


@pytest.fixture(scope="module")
def bounds_factory() -> AdaptersFactory:
    """The factory of the bounds tests, on a single server that is not asked anything at creation."""
    uri = Uri.create("http://localhost:8000")
    ctx = CTX(
        uri=uri,
        config=DekerConfig(
            uri=str(uri.raw_url),
            workers=1,
            read_timeout=3,
            write_lock_timeout=1,
            write_lock_check_interval=1,
            memory_limit=40000,
        ),
        storage_adapter=HDF5StorageAdapter,
        executor=ThreadPoolExecutor(max_workers=1),
    )
    with patch("deker_server_adapters.factory.request_and_apply_config"):
        factory = AdaptersFactory(ctx, uri=uri)
    try:
        yield factory
    finally:
        factory.close()


@pytest.fixture(scope="module")
def bounds_array(bounds_factory: AdaptersFactory) -> Array:
    """A 10x10x10 int32 array with a labelled and a time axis for the bounds tests."""
    collection = Collection(
        name="bounds",
        schema=ArraySchema(dimensions=BOUNDS_DIMENSIONS, dtype=np.int32),
        adapter=bounds_factory.get_collection_adapter(),
        factory=bounds_factory,
        storage_adapter=HDF5StorageAdapter,
    )
    return Array(collection, bounds_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter))


@pytest.fixture(scope="module")
def bounds_varray(bounds_factory: AdaptersFactory) -> VArray:
    """A 10x10x10 int32 varray of 2x2x2 Arrays with a labelled and a time axis for the bounds tests."""
    collection = Collection(
        name="bounds_v",
        schema=VArraySchema(dimensions=BOUNDS_DIMENSIONS, dtype=np.int32, vgrid=(2, 2, 2)),
        adapter=bounds_factory.get_collection_adapter(),
        factory=bounds_factory,
        storage_adapter=HDF5StorageAdapter,
    )
    return VArray(
        collection=collection,
        adapter=bounds_factory.get_varray_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        array_adapter=bounds_factory.get_array_adapter(collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes={},
        custom_attributes={},
        id_=str(uuid4()),
    )


@pytest.fixture
def varray_with_attributes(
    varray_collection_with_primary_attributes: Collection, adapter_factory: AdaptersFactory, primary_attributes: dict
) -> VArray:
    return VArray(
        collection=varray_collection_with_primary_attributes,
        adapter=adapter_factory.get_varray_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter),
        array_adapter=adapter_factory.get_array_adapter(varray_collection.path, storage_adapter=HDF5StorageAdapter),
        primary_attributes=primary_attributes,
        custom_attributes={},
        id_=str(uuid4()),
    )


@pytest.fixture
def rate_limits_headers() -> dict:
    return {"RateLimit-Limit": "10", "RateLimit-Remaining": "10", "RateLimit-Reset": "60"}


@pytest.fixture
def array_url_path(array: Array) -> str:
    return f"/{get_api_version()}/collection/{array.collection}/array/by-id/{array.id}"


@pytest.fixture
def mock_status(mode: str, request: pytest.FixtureRequest, status: str):
    if mode == CLUSTER_MODE and status == REBALANCING_STATUS:
        request.getfixturevalue("mocked_filestatus_check_unmoved")
