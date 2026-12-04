from collections.abc import Generator
from typing import NoReturn

from cantok import AbstractToken, DefaultToken
from deker import Collection
from deker.ABC import BaseCollectionAdapter
from deker.errors import DekerCollectionAlreadyExistsError, DekerCollectionNotExistsError
from deker.tools.decorators import check_ctx_state
from deker.uri import Uri
from deker_tools.cancel import check, mark_started
from deker_tools.typings import Sentinel, SentinelType
from httpx import Response

from deker_server_adapters.base import (
    BaseServerAdapterMixin,
    deletion_kwargs,
    raise_for_status,
    server_message,
    server_parameters,
    success_body,
    timeout_kwargs,
)
from deker_server_adapters.consts import BAD_REQUEST, COLLECTION_NAME_PARAM, NOT_FOUND, STATUS_CREATED, STATUS_OK
from deker_server_adapters.errors import DekerServerError
from deker_server_adapters.httpx_client import HttpxClient
from deker_server_adapters.utils.requests import make_request
from deker_server_adapters.utils.version import get_api_version


def raise_for_collection_status(response: Response | None, message: str) -> NoReturn:
    """Raise the error of deker for a response of the server to an operation of a collection which is not 200.

    :param response: the response, ``None`` when no node answered
    :param message: what the adapter was doing
    :raises DekerCollectionNotExistsError: if the server answered 404, whatever its ``parameters``: a route of a
      collection has nothing else to miss
    :raises DekerServerError: for any other status, or if no node answered, as ``raise_for_status`` reads it
    """
    if response is not None and response.status_code == NOT_FOUND:
        raise DekerCollectionNotExistsError(f"{message}: {server_message(response)}")
    raise_for_status(response, message)


class ServerCollectionAdapter(BaseServerAdapterMixin, BaseCollectionAdapter[Uri]):
    """Adapter of the collections of a DEKER™ server: every operation is a request to its API."""

    client: HttpxClient
    metadata_version = "0.2"

    @property
    def collection_url_prefix(self) -> str:
        """Return the path prefix of one collection in the API, with the API version."""
        return f"{get_api_version()}/collection"

    @property
    def collections_url_prefix(self) -> str:
        """Return the path prefix of the collections list in the API, with the API version."""
        return f"{get_api_version()}/collections"

    @check_ctx_state
    def delete(self, collection: "Collection", *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Delete collection from server: one request, the server deletes it and empties its trash.

        A collection deleted already is not an error, as with the local adapters: the server answers 404 naming the
        collection in its ``parameters``, and the deletion returns.

        :param collection: Deker's collection instance
        :param background: sent to the server: it answers right after the deletion and empties its trash in the
          background; it also sets how long the request waits, see ``deletion_kwargs``
        :param _empty_trash: taken for the common signature of the adapters and not used here: the server empties its
          trash after each deletion it makes, by ``background``
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server answered 404 without naming the collection
        :raises DekerClusterError: if the server answered 503: it cannot take the request now
        :raises DekerServerError: if the server answered anything else but 200
        """
        check(token)
        mark_started(token)
        response = self.client.request(
            "DELETE",
            f"/{self.collection_url_prefix}/{collection.name}",
            token=token,
            **deletion_kwargs(background=background, write_lock_timeout=self.ctx.config.write_lock_timeout),
        )

        if response.status_code == STATUS_OK:
            return

        if response.status_code == NOT_FOUND and COLLECTION_NAME_PARAM in server_parameters(response):
            return  # deleted already: not an error, as with the local adapters

        raise_for_collection_status(response, "Collection wasn't deleted")

    @check_ctx_state
    def create(self, collection: "Collection", *, timeout: int | SentinelType, token: AbstractToken) -> None:
        """Create collection on the server.

        :param collection: Deker's collection instance
        :param timeout: seconds to wait for the lock of the collection, sent to the server; ``Sentinel`` - the
          default of the server
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionAlreadyExistsError: if the server rejected the name as taken
        :raises DekerClusterError: if the server answered 503: it cannot take the request now
        :raises DekerServerError: if the server answered anything else but 201
        """
        check(token)
        data = collection.as_dict
        request_kwargs = timeout_kwargs(timeout=timeout, default=self.ctx.config.write_lock_timeout)
        mark_started(token)
        response = self.client.request(
            "POST", f"/{self.collections_url_prefix}", json=data, token=token, **request_kwargs
        )
        if response.status_code == STATUS_CREATED:
            return

        if response.status_code == BAD_REQUEST and COLLECTION_NAME_PARAM in server_parameters(response):
            raise DekerCollectionAlreadyExistsError

        raise_for_status(response, "Collection wasn't created")

    @check_ctx_state
    def read(self, name: str) -> dict:
        """Read collection metadata.

        :param name: Name of collection
        :returns: collection metadata as a dict
        :raises DekerCollectionNotExistsError: if the server answered 404
        :raises DekerServerError: if the server answered anything else but 200, or sent a body that is not the metadata
        """
        url = f"{self.collection_url_prefix}/{name}"
        if self.client.cluster_mode:
            response = make_request(url=url, nodes=self.nodes_urls, client=self.client, token=DefaultToken())
        else:
            response = self.client.get(url)

        message = f"Couldn't get the collection {name=}"
        if response and response.status_code == STATUS_OK:
            return success_body(response, message, dict)

        raise_for_collection_status(response, message)

    @check_ctx_state
    def clear(self, collection: "Collection", *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Remove every array of the collection on the server: one request, the server clears it and empties its trash.

        :param collection: Instance of Deker's collection
        :param background: sent to the server: it answers right after the clearing and empties its trash in the
          background; it also sets how long the request waits, see ``deletion_kwargs``
        :param _empty_trash: taken for the common signature of the adapters and not used here: the server empties its
          trash after each clearing it makes, by ``background``
        :param token: token of the write operation
        :raises TokenCancelledError: if the token is cancelled before the request is sent
        :raises DekerCollectionNotExistsError: if the server answered 404
        :raises DekerClusterError: if the server answered 503: it cannot take the request now
        :raises DekerTimeoutError: if the server answered 504
        :raises DekerServerError: if the server answered anything else but 200
        """
        check(token)
        array_type = "varrays" if collection.varray_schema else "arrays"
        mark_started(token)
        response = self.client.request(
            "PUT",
            f"/{self.collection_url_prefix}/{collection.name}/{array_type}",
            json=[],
            token=token,
            **deletion_kwargs(background=background, write_lock_timeout=self.ctx.config.write_lock_timeout),
        )

        if response.status_code == STATUS_OK:
            return

        raise_for_collection_status(response, f"Couldn't clear the collection {collection.name}")

    @check_ctx_state
    def empty_trash(self, *, background: bool) -> None:
        """Remove everything from the trash of the server: ``DELETE /trash``.

        :param background: the server answers at once and removes in the background, its error goes to its log; it
          also sets how long the request waits, see ``deletion_kwargs``
        :raises DekerClusterError: if the server answered 503: it cannot take the request now
        :raises DekerTimeoutError: if the server answered 504
        :raises DekerServerError: if the server answered anything else but 200, for instance 500 when the trash is not
          emptied completely
        """
        response = self.client.delete(
            f"/{get_api_version()}/trash",
            **deletion_kwargs(background=background, write_lock_timeout=self.ctx.config.write_lock_timeout),
        )
        if response.status_code == STATUS_OK:
            return

        raise_for_status(response, "The trash wasn't emptied")

    @property
    def collections_resource(self) -> Uri:
        """Get the uri of the collections resource of the server."""
        return Uri.create(str(self.client.base_url)) / self.collection_url_prefix

    @check_ctx_state
    def is_deleted(self, collection: Collection) -> bool:
        """Check if collection is deleted: not checked, the server answers 404 to a deleted collection.

        :param collection: Collection instance
        :returns: always ``False``
        """
        return False

    @check_ctx_state
    def __iter__(self) -> Generator[dict, None, None]:
        """Iterate over the metadata of the collections of the server.

        :yields: the metadata of every collection
        :raises DekerServerError: if the server answered anything but 200, or sent a body that is not their list
        """
        nodes = [node.url.raw_url for node in self.nodes] if self.client.cluster_mode else [str(self.client.base_url)]
        all_collections_response = make_request(
            url=self.collections_url_prefix, nodes=nodes, client=self.client, token=DefaultToken()
        )
        if all_collections_response is None or all_collections_response.status_code != STATUS_OK:
            raise DekerServerError(
                Sentinel if all_collections_response is None else all_collections_response,
                "Couldn't get list of collections",
            )

        yield from success_body(all_collections_response, "Couldn't get list of collections", list)
