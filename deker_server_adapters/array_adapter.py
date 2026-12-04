import builtins

from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

from cantok import AbstractToken
from deker.ABC.base_adapters import BaseArrayAdapter, BaseStorageAdapter
from deker.arrays import Array
from deker.ctx import CTX
from deker.uri import Uri

from deker_server_adapters.base import ServerArrayAdapterMixin
from deker_server_adapters.consts import ArrayType
from deker_server_adapters.httpx_client import HttpxClient

if TYPE_CHECKING:
    from deker import Collection


class ServerArrayAdapter(ServerArrayAdapterMixin[Array], BaseArrayAdapter[Uri]):
    """Adapter of the ``Arrays`` of a collection on a DEKER™ server.

    In cluster mode an ``Array`` lives on the node the hash ring picks by its primary attributes.
    """

    client: HttpxClient
    type = ArrayType.array
    executor: ThreadPoolExecutor

    def __init__(
        self,
        collection_path: Uri,
        ctx: CTX,
        executor: ThreadPoolExecutor,
        storage_adapter: builtins.type["BaseStorageAdapter"],  # `type` is shadowed by the class attribute
    ) -> None:
        """ServerArrayAdapter constructor.

        :param collection_path: uri of the collection
        :param ctx: context of the client
        :param executor: thread pool the Arrays of a VArray are processed in
        :param storage_adapter: type of the adapter of the files, unused on the server side
        """
        super().__init__(
            collection_path,
            ctx,
            executor,
            storage_adapter,
        )
        self.executor = executor

    def delete_all_by_vid(self, vid: str, collection: "Collection", *, token: AbstractToken) -> None:
        """Do nothing: the request of ``delete`` of the VArray has deleted its Arrays on the server already.

        The server deletes a VArray whole: its symlink, every Array it is made of and its json file, as
        ``delete_main_file`` of the VArray adapter says. Nothing is left for the client to find or to send.

        :param vid: not used: see above
        :param collection: not used: see above
        :param token: not used: the deletion of the VArray has checked it and sent its request before
        """
