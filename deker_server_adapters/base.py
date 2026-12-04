import logging
import warnings

from collections.abc import Generator
from typing import TYPE_CHECKING, Any, NoReturn, Optional, cast

import numpy as np

from cantok import AbstractToken, DefaultToken
from deker import Array, Collection, VArray
from deker.ABC.base_adapters import IArrayAdapter
from deker.ctx import CTX
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerAttributesError,
    DekerCollectionNotExistsError,
    DekerInstanceNotExistsError,
    DekerLockError,
    DekerMemoryError,
    DekerTimeoutError,
    DekerVSubsetError,
)
from deker.tools.array import get_id
from deker.tools.attributes import (
    deserialize_attribute_nested_tuples,
    serialize_attribute_nested_tuples,
    serialize_attribute_value,
)
from deker.tools.time import convert_datetime_attrs_to_iso
from deker.types import ArrayMeta, Data, Numeric, Slice
from deker.types.private.typings import ArrayT
from deker.uri import Uri
from deker_tools.cancel import check, mark_started, resolve_timeout
from deker_tools.hash_ring import HashRing
from deker_tools.slices import slices_to_str
from deker_tools.typings import SentinelType, is_sentinel
from httpx import Response, Timeout, TimeoutException
from numpy import ndarray

from deker_server_adapters.cluster_config import ClusterConfig, Node
from deker_server_adapters.consts import (
    ARRAY_NOT_FOUND_PARAMS,
    ATTRIBUTES_DICTIONARIES,
    BAD_REQUEST,
    COLLECTION_NAME_PARAM,
    CONTENT_TOO_LARGE,
    EXCEPTION_CLASS_PARAM_NAME,
    LOCKED,
    NETWORK_TIMEOUT_MARGIN,
    NOT_FOUND,
    READ_CHUNK_SIZE,
    RETRY_AFTER_HEADER,
    SERVICE_UNAVAILABLE,
    STATUS_CREATED,
    STATUS_OK,
    TIMEOUT,
    TIMEOUT_PARAM,
    WRITTEN_PARTLY,
    ArrayType,
)
from deker_server_adapters.errors import (
    DekerClusterError,
    DekerServerError,
    DekerTimeoutServer,
    FilteringByIdInClusterIsForbidden,
    server_body,
)
from deker_server_adapters.httpx_client import HttpxClient
from deker_server_adapters.utils.requests import make_request, request_in_cluster

if TYPE_CHECKING:
    from deker.ABC.base_adapters import BaseArrayAdapter, BaseVArrayAdapter
    from deker.ABC.base_schemas import BaseArraysSchema

logger = logging.getLogger(__name__)


def success_body(response: Response, message: str, kind: type[dict] | type[list]) -> Any:
    """Parse the JSON of a successful response of the server.

    :param response: the successful response
    :param message: what the adapter was doing
    :param kind: ``dict`` for a JSON object, ``list`` for a JSON list
    :returns: the parsed body, of the kind; typed as the JSON it is, the callers know its content (the metadata of an
      array is ``ArrayMeta``)
    :raises DekerServerError: if the body is not JSON, not UTF-8, or not of the kind
    """
    try:
        body = response.json()
    except ValueError:  # JSONDecodeError and UnicodeDecodeError are both ValueError
        body = None
    if not isinstance(body, kind):
        raise DekerServerError(response, f"{message}: the body of the response is not the expected JSON")
    return body


def server_message(response: Response) -> str:
    """Get the message of an error response of the server.

    :param response: the error response
    :returns: the ``message`` of its JSON body, or the whole body as text when it is not such JSON; a byte that is
      not UTF-8 is replaced with U+FFFD in the text
    """
    body = server_body(response)
    if "message" in body:
        return str(body["message"])
    return response.text


def server_parameters(response: Response) -> list[str]:
    """Get the names of the parameters an error response of the server blames.

    :param response: the error response
    :returns: the names in the ``parameters`` list of its JSON body; empty when the body is not such JSON
    """
    parameters = server_body(response).get("parameters")
    if not isinstance(parameters, list):
        return []
    return [name for name in parameters if isinstance(name, str)]


def collection_not_found(response: Response) -> bool:
    """Tell whether a response of the server is the 404 of a collection that does not exist.

    The server names ``collection_name`` in the ``parameters`` of such a 404, whatever else they name; the text of the
    answer is never read.

    :param response: the response
    :returns: ``True`` for a 404 naming the collection in its ``parameters``
    """
    return response.status_code == NOT_FOUND and COLLECTION_NAME_PARAM in server_parameters(response)


def serialize_attributes(attributes: dict) -> dict:
    """Serialize the attributes of an Array or a VArray for the JSON of a request, as DEKER writes its metadata.

    A datetime becomes its ISO string, a complex number its string, a NumPy number a Python one, a tuple a tuple of
    serialized elements (``serialize_attribute_value`` of DEKER); the server reads them back by the schema.

    :param attributes: the values by the names of the attributes
    :returns: the serialized values by the same names
    """
    return {name: serialize_attribute_value(value) for name, value in attributes.items()}


def retry_after_of(response: Response) -> int | None:
    """Read the seconds of the Retry-After header of a response.

    :param response: the response
    :returns: the seconds, ``None`` when the header is absent or not a number
    """
    value = response.headers.get(RETRY_AFTER_HEADER)
    if value is None or not value.strip().isdigit():
        return None
    return int(value)


def timeout_kwargs(*, timeout: int | SentinelType, default: int) -> dict[str, Any]:
    """Build the arguments of a request for the timeout of its operation.

    The server gets the timeout only when the call gave it, otherwise it applies its own default. The http client
    waits for the answer as long as the operation may take on the server, and ``NETWORK_TIMEOUT_MARGIN`` more.

    :param timeout: seconds the call gave to the operation, or ``Sentinel``
    :param default: seconds of the setting of the client the timeout of the operation defaults to
    :returns: the ``timeout`` of the http client, and the ``params`` with the timeout when the call gave it
    """
    kwargs: dict[str, Any] = {"timeout": Timeout(resolve_timeout(timeout, default) + NETWORK_TIMEOUT_MARGIN)}
    if not is_sentinel(timeout):
        kwargs["params"] = {TIMEOUT_PARAM: str(timeout)}
    return kwargs


def deletion_kwargs(*, background: bool, write_lock_timeout: int) -> dict[str, Any]:
    """Build the arguments of the request of a deletion, of a clearing of a collection or of an emptying of the trash.

    With ``background`` the server answers once the files are moved to its trash, which takes ``write_lock_timeout``
    at most: the http client waits that long and ``NETWORK_TIMEOUT_MARGIN`` more. Without it the server answers once
    its trash is emptied, which no setting bounds: the request goes with ``timeout=None``, the own value of httpx for
    no timeout. It is given to the request itself, so a timeout the http client was built with (``httpx_conf`` of the
    client) does not cut the wait.

    :param background: sent to the server: it answers right after the moves and empties its trash in the background
    :param write_lock_timeout: seconds of the setting of the client the server may wait for a file with
    :returns: the ``params`` with the background, and the ``timeout`` of the http client for this request
    """
    timeout = Timeout(write_lock_timeout + NETWORK_TIMEOUT_MARGIN) if background else None
    return {"params": {"background": str(background).lower()}, "timeout": timeout}


def raise_for_status(response: Response | None, message: str) -> NoReturn:
    """Raise the error of deker for a response of the server which is not 200.

    :param response: the response, ``None`` when no node answered
    :param message: what the adapter was doing, for the generic error
    :raises DekerArrayAlreadyExistsError: if the server answered 400 with the ``class`` DekerArrayAlreadyExistsError:
      the Array or the VArray exists already
    :raises DekerAttributesError: if the server answered 400 with the ``class`` DekerAttributesError: the attributes do
      not fit the schema; it names the dictionaries of the ``parameters`` of the answer
    :raises DekerCollectionNotExistsError: if the server answered 404 naming the collection in its ``parameters``:
      the collection does not exist, whatever else they name
    :raises DekerInstanceNotExistsError: if the server answered 404 naming the Array or the VArray in its
      ``parameters`` and not the collection: the collection is there, the Array or the VArray does not exist
    :raises DekerLockError: if the server answered 423: the array is held by another process
    :raises DekerMemoryError: if the server answered 413 with the ``class`` DekerMemoryError: the subset does not fit
      the memory limit of the server; with the text of the server
    :raises DekerVSubsetError: if the server answered 409: some Arrays of the VArray could not be written
    :raises DekerTimeoutError: if the server answered 504: the read timeout of the operation is over
    :raises DekerClusterError: if the server answered 503: it cannot take the request now, with the seconds to wait
    :raises DekerServerError: for any other status, or if no node answered
    """
    if response is None:
        raise DekerServerError(message=message)
    if response.status_code == BAD_REQUEST:
        class_name = server_body(response).get(EXCEPTION_CLASS_PARAM_NAME)
        if class_name == DekerArrayAlreadyExistsError.__name__:
            raise DekerArrayAlreadyExistsError(f"{message}: {server_message(response)}")
        if class_name == DekerAttributesError.__name__:
            parameters = server_parameters(response)
            raise DekerAttributesError(
                f"{message}: {server_message(response)}",
                dictionaries=tuple(name for name in ATTRIBUTES_DICTIONARIES if name in parameters),
            )
    if collection_not_found(response):
        raise DekerCollectionNotExistsError(f"{message}: {server_message(response)}")
    if response.status_code == NOT_FOUND and any(
        name in ARRAY_NOT_FOUND_PARAMS for name in server_parameters(response)
    ):
        raise DekerInstanceNotExistsError(f"{message}: {server_message(response)}")
    if (
        response.status_code == CONTENT_TOO_LARGE
        and server_body(response).get(EXCEPTION_CLASS_PARAM_NAME) == DekerMemoryError.__name__
    ):
        raise DekerMemoryError(server_message(response))
    if response.status_code == LOCKED:
        raise DekerLockError(server_message(response))
    if response.status_code == WRITTEN_PARTLY:
        raise DekerVSubsetError(server_message(response), [])
    if response.status_code == TIMEOUT:
        raise DekerTimeoutError(f"{message}: {server_message(response)}")
    if response.status_code == SERVICE_UNAVAILABLE:
        retry_after = retry_after_of(response)
        logger.error(
            "%s: %s answered 503 %s, retry after %s s",
            message,
            response.url.host,
            server_message(response),
            retry_after,
        )
        raise DekerClusterError(response, message, retry_after=retry_after)
    raise DekerServerError(response, message)


def create_array_from_meta(
    type: ArrayType,
    *args: Any,
    **kwargs: Any,
) -> Array | VArray:
    r"""Build an Array or a VArray from its metadata, by the kind.

    :param type: kind of the array
    :param \*args: arguments of ``_create_from_meta``
    :param \**kwargs: keyword arguments of ``_create_from_meta``
    :returns: Array or VArray built from its meta
    """
    class_ = type.value
    return class_._create_from_meta(*args, **kwargs)


class BaseServerAdapterMixin:
    """Mixin for network communication: the http client, the hash ring and the nodes shared through the context."""

    ctx: CTX

    @property
    def client(self) -> HttpxClient:
        """Return the http client shared by the adapters of the context."""
        # We don't need to worry about passing args here, cause it's a singleton.
        return self.ctx.extra["httpx_client"]

    @property
    def hash_ring(self) -> HashRing[Node]:
        """Return the hash ring of the cluster.

        :raises AttributeError: in the single server mode, which has no ring
        """
        hash_ring = self.ctx.extra.get("hash_ring")
        if not hash_ring:
            msg = "Attempt to use cluster logic in single server mode"
            raise AttributeError(msg)
        return hash_ring

    @property
    def nodes(self) -> list[Node]:
        """Return the nodes of the cluster, or the single server as the only node."""
        config: ClusterConfig | None = self.ctx.extra.get("cluster_config")
        if not config:
            host, port = self.ctx.uri.netloc.split(":")
            return [Node(host=host, port=port, protocol=self.ctx.uri.scheme)]
        return config.current

    @property
    def nodes_urls(self) -> list[str]:
        """Raw urls of the nodes."""
        return [node.url.raw_url for node in self.nodes]


class ServerArrayAdapterMixin(BaseServerAdapterMixin, IArrayAdapter[Uri, ArrayT]):
    """Mixin with server logic for adapters.

    ``ArrayT`` is the kind of arrays the adapter manages: ``Array`` or ``VArray``.
    """

    type: ArrayType

    def __merge_node_and_collection_path(self, node: str) -> str:
        """Create new url from collection_path path and node host.

        :param node: Node to merge with
        :returns: node host joined with the collection path
        """
        return f"{node.rstrip('/')}{self.collection_path.path}"

    @property
    def path_stripped(self) -> str:
        """Get the path of the collection uri without the trailing slash."""
        return self.collection_path.path.rstrip("/")

    def __post_array(
        self, array: ArrayT | dict, kwargs: dict[str, Any], *, timeout: int | SentinelType, token: AbstractToken
    ) -> Response:
        """Send the request creating an array and check that it was created.

        :param array: Array/VArray instance or its description, used to pick the node in cluster mode
        :param kwargs: json body of the request
        :param timeout: seconds the call gave to the creation, or ``Sentinel``
        :param token: token of the write operation; its start flag is closed right before the request
        :returns: the server response
        :raises DekerArrayAlreadyExistsError: if the server has the array already
        :raises DekerAttributesError: if the server refused the attributes
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerServerError: if the server answered anything but 201
        """
        request_kwargs: dict[str, Any] = {
            "json": kwargs,
            **timeout_kwargs(timeout=timeout, default=self.ctx.config.write_lock_timeout),
        }
        url = f"{self.path_stripped}/{self.type.name}s"
        mark_started(token)
        if self.type == ArrayType.array and self.client.cluster_mode:
            response = request_in_cluster(
                url, array, self.ctx, method="POST", request_kwargs=request_kwargs, token=token
            )
        else:
            response = self.client.request("POST", url, token=token, **request_kwargs)

        if response is None or response.status_code != STATUS_CREATED:
            raise_for_status(response, f"Couldn't create the {self.type.name}")
        return response

    def create(self, array: ArrayT | dict, *, timeout: int | SentinelType, token: AbstractToken) -> ArrayT:
        """Create array on server.

        :param array: Array/VArray instance; a dict is accepted for backward compatibility only,
            see ``create_from_dict``
        :param timeout: seconds the call gave to the creation, sent to the server; ``Sentinel`` - the default of
          the server
        :param token: token of the write operation
        :returns: the same instance, once it is created on the server
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerArrayAlreadyExistsError: if the server has the array already
        :raises DekerAttributesError: if the server refused the attributes
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerServerError: if the server answered anything but 201
        """
        check(token)
        if isinstance(array, dict):
            return self.create_from_dict(array, timeout=timeout, token=token)

        kwargs = {
            "primary_attributes": serialize_attributes(array.primary_attributes),
            "custom_attributes": serialize_attributes(array.custom_attributes),
            "id_": array.id,
        }
        self.__post_array(array, kwargs, timeout=timeout, token=token)
        return array

    # TODO: remove in 3.0.0 together with the dict branch of ``create``
    def create_from_dict(self, data: dict, *, timeout: int | SentinelType, token: AbstractToken) -> ArrayT:
        """Create array on server from its description and build the instance from the server response.

        .. deprecated:: 2.0.0
           Deker creates arrays from instances only; this method will be removed in 3.0.0.

        :param data: dict with ``primary_attributes``, ``custom_attributes``, ``collection``, ``adapter``,
            ``array_adapter`` for a VArray, and an optional ``id_``; without an id the server assigns one
            (in cluster mode the id is generated by the client, as the node is picked by it)
        :param timeout: seconds the call gave to the creation, sent to the server; ``Sentinel`` - the default of
          the server
        :param token: token of the write operation
        :returns: Array/VArray built from the description and the id in the server response
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerServerError: if the server answered anything but 201 or the response has no id
        """
        check(token)
        warnings.warn(
            "Creating arrays from a dict is deprecated and will be removed in 3.0.0; "
            "pass an Array or VArray instance to create instead",
            DeprecationWarning,
            stacklevel=2,
        )
        primary_attributes = data["primary_attributes"]
        custom_attributes = data["custom_attributes"]
        id_ = data.get("id_") or (self.client.cluster_mode and get_id() or None)
        data["id_"] = id_

        kwargs = {
            "primary_attributes": serialize_attributes(primary_attributes),
            "custom_attributes": serialize_attributes(custom_attributes),
            "id_": id_,
        }
        response = self.__post_array(data, kwargs, timeout=timeout, token=token)

        try:
            body = response.json()
        except ValueError:  # not JSON or not UTF-8
            raise DekerServerError(response, "Couldn't parse json") from None

        instance_id = body.get("id")
        if not instance_id:
            raise DekerServerError(response, "Server response doesn't contain ID field")

        kwargs = {
            "collection": data["collection"],
            "adapter": data["adapter"],
            "id_": instance_id,
            "primary_attributes": data["primary_attributes"],
            "custom_attributes": data["custom_attributes"],
        }

        model = self.type.value
        if model == VArray:
            kwargs["array_adapter"] = data["array_adapter"]
        return cast("ArrayT", model(**kwargs))

    def read_meta(self, array: ArrayT) -> ArrayMeta:
        """Read metadata of (v)array from the server.

        :param array: Instance of (v)array
        :returns: the metadata
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerInstanceNotExistsError: if the server has no such array
        :raises DekerLockError: if the array is held by another process
        :raises DekerServerError: if the server answered anything but 200
        """
        url = f"{self.path_stripped}/{self.type.name}/by-id/{array.id}"

        # Only Varray can be located on different nodes yet.
        if self.type == ArrayType.varray and self.client.cluster_mode:
            response = make_request(
                url=url, nodes=self.nodes_urls, client=self.client, retry_on_hash_failure=True, token=DefaultToken()
            )
        elif self.client.cluster_mode:
            response = request_in_cluster(url, array, self.ctx, True, token=DefaultToken())
        else:
            response = self.client.get(url)

        if response is None or response.status_code != STATUS_OK:
            raise_for_status(response, "Couldn't fetch an array")

        return success_body(response, "Couldn't fetch an array", dict)

    def update_meta_custom_attributes(
        self,
        array: ArrayT,
        attributes: dict,
        *,
        timeout: int | SentinelType,
        token: AbstractToken,
    ) -> None:
        """Update custom attributes of (v)array on the server.

        :param array: Instance of (v)array
        :param attributes: dict with attributes to update
        :param timeout: seconds to wait for the lock of the file, sent to the server; ``Sentinel`` - the default of
          the server
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerAttributesError: if the server refused the attributes
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerInstanceNotExistsError: if the server has no such array
        :raises DekerLockError: if the array is held by another process
        :raises DekerServerError: if the server answered anything but 200
        """
        check(token)
        # Writing is always on leader node for non array

        url = f"{self.path_stripped}/{self.type.name}/by-id/{array.id}"
        request_kwargs: dict[str, Any] = {
            "json": {"custom_attributes": serialize_attributes(attributes)},
            **timeout_kwargs(timeout=timeout, default=self.ctx.config.write_lock_timeout),
        }
        mark_started(token)
        if self.client.cluster_mode and self.type == ArrayType.array:
            response = request_in_cluster(
                url, array, self.ctx, should_check_status=True, method="PUT", request_kwargs=request_kwargs, token=token
            )
        else:
            response = self.client.request("PUT", url, token=token, **request_kwargs)
        if response is None or response.status_code != STATUS_OK:
            raise_for_status(response, "Couldn't update attributes")

    def delete(self, array: ArrayT, *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Delete array on server: one request, the server deletes the whole Array or VArray and empties its trash.

        An array deleted already, or one of a deleted collection, is not an error: the deletion returns, as the
        local adapters do.

        :param array: Array/Varray to be deleted
        :param background: sent to the server: it answers right after the deletion and empties its trash in the
          background; it also sets how long the request waits, see ``deletion_kwargs``
        :param _empty_trash: taken for the common signature of the adapters and not used here: the server empties its
          trash after each deletion it makes, by ``background``
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerLockError: if the server answered 423
        :raises DekerServerError: if the server answered anything but 200 or the 404 of a missing array or collection
        """
        check(token)
        url = f"{self.path_stripped}/{self.type.name}/by-id/{array.id}"
        request_kwargs = deletion_kwargs(background=background, write_lock_timeout=self.ctx.config.write_lock_timeout)

        mark_started(token)
        if self.client.cluster_mode and self.type == ArrayType.array:
            response = request_in_cluster(
                url,
                array,
                self.ctx,
                should_check_status=True,
                method="DELETE",
                request_kwargs=request_kwargs,
                token=token,
            )
        else:
            response = self.client.request("DELETE", url, token=token, **request_kwargs)

        if response is None or response.status_code != STATUS_OK:
            try:
                raise_for_status(response, f"Couldn't delete the {self.type.name}")
            except (DekerCollectionNotExistsError, DekerInstanceNotExistsError):
                return  # deleted already, or its collection is: not an error, as with the local adapters

    def empty_trash(self, *, background: bool) -> None:
        """Do nothing: the server empties its trash after each deletion it makes, by the background of the request.

        :param background: not used: see above
        """

    @staticmethod
    def _fill_from_response(result: ndarray, response: Response) -> None:
        """Copy the response body chunk by chunk into ``result``.

        :param result: array to fill, its byte size must match the body
        :param response: streamed response with the raw array bytes
        :raises DekerServerError: if the body size differs from the array size
        """
        buffer = result.reshape(-1).view(np.uint8)
        offset = 0
        for chunk in response.iter_bytes(READ_CHUNK_SIZE):
            end = offset + len(chunk)
            if end > buffer.size:
                raise DekerServerError(response, f"Server sent more than {buffer.size} bytes for the subset")
            buffer[offset:end] = np.frombuffer(chunk, dtype=np.uint8)
            offset = end
        if offset != buffer.size:
            raise DekerServerError(response, f"Server sent {offset} bytes for the subset, {buffer.size} expected")

    def read_data(
        self,
        array: ArrayT,
        bounds: Slice,
        *,
        timeout: int | SentinelType,
        token: AbstractToken,
    ) -> Numeric | ndarray:
        """Read data from array/varray, streaming the response into an array of the shape of the bounds.

        :param array: From what array we read
        :param bounds: What part of array we read
        :param timeout: seconds of the read, sent to the server; ``Sentinel`` - the default of the server
        :param token: token of the read operation
        :returns: data within the bounds; a scalar for a single cell
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerInstanceNotExistsError: if the server has no such array
        :raises DekerLockError: if the array is held by a writer
        :raises DekerTimeoutError: if the server answered 504: the read took longer than its timeout
        :raises DekerMemoryError: if the subset does not fit the memory limit of the server
        :raises DekerServerError: if the server answered anything but 200, or sent a body of another size
        :raises DekerTimeoutServer: if the server did not answer in time
        """
        check(token)
        bounds_ = slices_to_str(bounds)
        url = f"{self.path_stripped}/{self.type.name}/by-id/{array.id}/subset/{bounds_}/data"
        request_kwargs: dict[str, Any] = {
            "headers": {"Accept": "application/octet-stream"},
            **timeout_kwargs(timeout=timeout, default=self.ctx.config.read_timeout),
        }
        try:
            if self.client.cluster_mode:
                response = request_in_cluster(
                    url,
                    array,
                    self.ctx,
                    should_check_status=True,
                    request_kwargs=request_kwargs,
                    stream=True,
                    token=token,
                )
            else:
                response = self.client.request("GET", url, stream=True, **request_kwargs)
        except TimeoutException:
            raise DekerTimeoutServer(
                message=f"Timeout on {self.type.name} read {array}",
            )

        if response is None or response.status_code != STATUS_OK:
            raise_for_status(response, "Couldn't read the array")

        # the body is streamed straight into the result: no intermediate copy of the whole payload
        result = np.empty(array[bounds].shape, dtype=array.dtype)
        try:
            self._fill_from_response(result, response)
        except TimeoutException:
            raise DekerTimeoutServer(
                message=f"Timeout on {self.type.name} read {array}",
            )
        finally:
            response.close()
        if result.ndim == 0:
            return result[()]
        return result

    def __put_data(
        self,
        array: ArrayT,
        bounds: Slice,
        body: bytes,
        *,
        content_type: str,
        timeout: int | SentinelType,
        params: dict[str, str],
        token: AbstractToken,
    ) -> None:
        """Send the body of a write or of a clearing of a region of the array to the server.

        :param array: Array/Varray that will be updated
        :param bounds: Part of the array to update
        :param body: raw bytes of the region in the array dtype, or the JSON ``[]`` of a clearing
        :param content_type: the ``Content-Type`` of the body: ``application/octet-stream`` for the bytes of a write,
          ``application/json`` for a clearing; the server tells a clearing by both, because the bytes of a write may
          be ``[]`` too
        :param timeout: seconds to wait for the lock of each file, sent to the server; ``Sentinel`` - the default of
          the server
        :param params: query parameters of the request besides the timeout: the ``background`` of a clearing
        :param token: token of the write operation; its start flag is closed right before the request
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerInstanceNotExistsError: if the server has no such array
        :raises DekerLockError: if the array is held by another process
        :raises DekerVSubsetError: if some Arrays of the VArray could not be written, the others are written
        :raises DekerMemoryError: if the subset does not fit the memory limit of the server
        :raises DekerServerError: if the server answered anything but 200
        :raises DekerTimeoutServer: if the server did not answer in time
        """
        bounds_ = slices_to_str(bounds)
        url = f"{self.path_stripped}/{self.type.name}/by-id/{array.id}/subset/{bounds_}/data"
        request_kwargs: dict[str, Any] = {
            "headers": {"Content-Type": content_type},
            "content": body,
            **timeout_kwargs(timeout=timeout, default=self.ctx.config.write_lock_timeout),
        }
        request_kwargs["params"] = {**request_kwargs.get("params", {}), **params}
        mark_started(token)
        # We write (v)array through the node it belongs in cluster
        try:
            if self.client.cluster_mode:
                response = request_in_cluster(
                    url,
                    array,
                    self.ctx,
                    should_check_status=True,
                    method="PUT",
                    request_kwargs=request_kwargs,
                    token=token,
                )
            else:
                response = self.client.put(url, **request_kwargs)
        except TimeoutException:
            raise DekerTimeoutServer(
                message=f"Timeout on {self.type.name} update {array}",
            )

        if response is None or response.status_code != STATUS_OK:
            raise_for_status(response, "Couldn't update array")

    def update(
        self, array: ArrayT, bounds: Slice, data: Data, *, timeout: int | SentinelType, token: AbstractToken
    ) -> None:
        """Update array/varray on server.

        The data is validated and cast to the array dtype and the shape of the region before it is sent,
        the same way the local adapter stores it: a scalar fills the whole region.

        :param array: Array/Varray that will be updated
        :param bounds: Part of the array to update
        :param data: Data that will replace current values
        :param timeout: seconds to wait for the lock of each file, sent to the server; ``Sentinel`` - the default of
          the server
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerArrayTypeError: if the data cannot be cast to the array dtype without loss
        :raises IndexError: if the data shape does not match the region
        """
        check(token)
        processed = self._process_data(array.dtype, array.shape, data, bounds)
        region = np.broadcast_to(processed, array[bounds].shape)
        self.__put_data(
            array,
            bounds,
            region.tobytes(),
            content_type="application/octet-stream",
            timeout=timeout,
            params={},
            token=token,
        )

    def clear(
        self,
        array: ArrayT,
        bounds: Slice,
        *,
        timeout: int | SentinelType,
        background: bool,
        _empty_trash: bool,
        token: AbstractToken,
    ) -> None:
        """Clear a region of the array/varray on the server: the empty JSON list ``[]`` is sent for it.

        The server clears a region by this body of the ``application/json`` type only: the same two bytes sent as
        ``application/octet-stream`` are the data of a write, the values 91 and 93 of two uint8 cells for instance;
        empty bytes are refused.

        :param array: Instance of array/varray
        :param bounds: Part of the array/varray that will be cleared
        :param timeout: seconds to wait for the lock of each file, sent to the server; ``Sentinel`` - the default of
          the server
        :param background: sent to the server: it answers right after the clearing and empties its trash in the
          background
        :param _empty_trash: taken for the common signature of the adapters and not used: the server empties its
          trash after each clearing it makes, by ``background``
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server has no such collection
        :raises DekerInstanceNotExistsError: if the server has no such array
        :raises DekerServerError: if the server answered anything but 200
        :raises DekerTimeoutServer: if the server did not answer in time
        """
        check(token)
        self.__put_data(
            array,
            bounds,
            b"[]",
            content_type="application/json",
            timeout=timeout,
            params={"background": str(background).lower()},
            token=token,
        )

    def is_deleted(self, array: ArrayT) -> bool:
        """Check if array/varray was deleted on server: not checked, the server answers 404 to a deleted array.

        :param array: Instance of array/varray
        :returns: always ``False``
        """
        return False

    def __create_array_from_response(self, response: Response, kwargs: dict) -> ArrayT | None:
        """Create array from json meta.

        :param response: response from server
        :param kwargs: Kwargs for array creation
        :returns: array built from the response meta, or ``None`` if the response is empty
        """
        if response.status_code == NOT_FOUND:  # pragma: no cover  # guard: callers return None on 404 themselves
            return None
        if response.status_code == STATUS_OK:
            meta = success_body(response, "Couldn't fetch an array", dict)
            return cast("ArrayT", create_array_from_meta(**{**kwargs, "meta": meta}))

        raise DekerServerError(response, "Couldn't fetch an array")  # pragma: no cover  # guard: callers raise first

    def _response_by_primary_attributes(self, primary_attributes: dict, schema: "BaseArraysSchema") -> Response:
        """Ask the server for the array with the primary attributes.

        A tuple goes into the path as DEKER reads it back from its serialized form, as the server keeps it: a NumPy
        number inside becomes a Python one, a list a tuple.

        :param primary_attributes: Key attributes
        :param schema: Array or Varray schema
        :returns: the response with the metadata of the array, or the 404 of an array or a collection that is not there
        :raises DekerLockError: if the array is held by a writer
        :raises DekerServerError: if the server answered anything but 200 or 404
        """
        attrs = []
        primary_attributes = convert_datetime_attrs_to_iso(primary_attributes) or {}
        for attr in schema.primary_attributes or ():
            if attr.dtype == tuple:
                value = serialize_attribute_nested_tuples(primary_attributes[attr.name])
                attrs.append(str(deserialize_attribute_nested_tuples(value)))
            else:
                attrs.append(str(primary_attributes[attr.name]))

        primary_path = "/".join(attrs)

        # We read an Array through the node it belongs
        url = f"{self.path_stripped}/{self.type.name}/by-primary/{primary_path}"
        if self.client.cluster_mode:
            response = request_in_cluster(
                url, array={"primary_attributes": primary_attributes}, ctx=self.ctx, token=DefaultToken()
            )
        else:
            response = self.client.get(
                url,
            )
        if not response or response.status_code not in [STATUS_OK, NOT_FOUND]:
            raise_for_status(response, "Couldn't fetch array")
        return response

    def get_by_primary_attributes(
        self,
        primary_attributes: dict,
        schema: "BaseArraysSchema",
        collection: "Collection",
        array_adapter: "BaseArrayAdapter",
        varray_adapter: Optional["BaseVArrayAdapter"],
        *,
        for_deletion: bool = False,
    ) -> ArrayT | None:
        """Get array by given primary attribute.

        :param primary_attributes: Key attributes
        :param schema: Array or Varray schema
        :param collection: Collection instance
        :param array_adapter: Adapter of arrays
        :param varray_adapter: Adapter of varrays
        :param for_deletion: taken for the common signature of the adapters and not used: the server reads the
          metadata its own way
        :returns: matching Array or VArray, or ``None`` if nothing was found
        :raises DekerFilterError: if the attributes are not exactly the primary attributes of the schema
        :raises DekerServerError: if the server answered anything but 200 or 404
        """
        response = self._response_by_primary_attributes(
            self._check_primary_attributes(primary_attributes, schema), schema
        )
        if response.status_code == NOT_FOUND:
            return None
        return self.__create_array_from_response(
            response,
            {
                "type": self.type,
                "collection": collection,
                "array_adapter": array_adapter,
                "varray_adapter": varray_adapter,
            },
        )

    def get_id_by_primary_attributes(self, primary_attributes: dict, schema: "BaseArraysSchema") -> str | None:
        """Get the id of the array with the primary attributes: the server answers with the whole metadata anyway.

        DEKER asks it for the Arrays of a VArray: a collection that is not there is its error, not an Array missing,
        so a part of a VArray of a deleted collection is neither read as the fill value nor cleared as nothing.

        :param primary_attributes: Key attributes
        :param schema: Array or Varray schema
        :returns: the id, or ``None`` if the server has no such array
        :raises DekerFilterError: if the attributes are not exactly the primary attributes of the schema
        :raises DekerCollectionNotExistsError: if the server answered the 404 of a collection that does not exist
        :raises DekerServerError: if the server answered anything but 200 or 404, or its answer has no id
        """
        response = self._response_by_primary_attributes(
            self._check_primary_attributes(primary_attributes, schema), schema
        )
        if collection_not_found(response):
            raise_for_status(response, "Couldn't fetch array")
        if response.status_code == NOT_FOUND:
            return None
        id_ = success_body(response, "Couldn't fetch array", dict).get("id")
        if not isinstance(id_, str):
            raise DekerServerError(response, "Couldn't fetch array: the response has no id")
        return id_

    def get_by_id(
        self,
        id_: str,
        collection: "Collection",
        array_adapter: "BaseArrayAdapter",
        varray_adapter: Optional["BaseVArrayAdapter"],
        *,
        for_deletion: bool = False,
    ) -> ArrayT | None:
        """Get an array/varray by given ID.

        :param id_: ID of array/varray
        :param collection: Deker's collection instance
        :param array_adapter: Array adapter
        :param varray_adapter: Varray adapter
        :param for_deletion: taken for the common signature of the adapters and not used: the server reads the
          metadata its own way
        :returns: the array, or ``None`` if the server has none with the id
        :raises FilteringByIdInClusterIsForbidden: in cluster mode for a schema with primary attributes: the node
          of an array is chosen by them, not by the id
        :raises DekerLockError: if the array is held by a writer
        :raises DekerServerError: if the server answered anything but 200 or 404
        """
        url = f"{self.path_stripped}/{self.type.name}/by-id/{id_}"

        if self.client.cluster_mode:
            # Hash from ID and hash from primary attributes are different
            # So if schema has primary attributes,
            # it means that hash has been calculated using primary custom_attributes
            # Therefore, we cannot let filter by id.
            schema = collection.varray_schema or collection.array_schema
            if schema.primary_attributes:
                raise FilteringByIdInClusterIsForbidden

            response = request_in_cluster(url, {"id_": id_}, self.ctx, token=DefaultToken())
        else:
            response = self.client.get(
                url,
            )

        if not response or response.status_code not in [STATUS_OK, NOT_FOUND]:
            raise_for_status(response, "Couldn't fetch array")

        if response.status_code == NOT_FOUND:
            return None

        return self.__create_array_from_response(
            response,
            {
                "type": self.type,
                "collection": collection,
                "array_adapter": array_adapter,
                "varray_adapter": varray_adapter,
            },
        )

    def __iter__(self) -> Generator["ArrayMeta", None, None]:
        """Iterate over the metadata of the arrays of the collection; in cluster mode the Arrays of every node.

        A node that could not list the Arrays is skipped with a warning; the 404 of a deleted collection is its error.

        :yields: the metadata of every array
        :raises DekerCollectionNotExistsError: if the server answered the 404 of a collection that does not exist
        :raises DekerServerError: if the server could not list the VArrays, or sent a body that is not their list; a
          subclass or another error of deker as ``raise_for_status`` reads the answer
        """
        urls = [f"{self.collection_path.raw_url}/{self.type.name}s"]
        if self.type == ArrayType.array and self.client.cluster_mode:
            urls = [
                f"{self.__merge_node_and_collection_path(node.url.raw_url)}/{self.type.name}s" for node in self.nodes
            ]

        for url in urls:
            response = self.client.get(url)

            if response.status_code == STATUS_OK:
                yield from success_body(response, "Couldn't get list of arrays", list)
            elif self.type == ArrayType.array and not collection_not_found(response):
                logger.warning("Couldn't fetch arrays from node: %s", url)
            else:
                raise_for_status(response, "Couldn't get list of arrays")
