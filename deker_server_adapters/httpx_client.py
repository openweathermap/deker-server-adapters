from logging import getLogger
from typing import Any

from cantok import AbstractToken, DefaultToken
from deker.ctx import CTX
from deker.errors import DekerMemoryError
from deker_tools.cancel import TokenCancelledError, check
from deker_tools.typings import Sentinel, SentinelType, is_sentinel
from httpx import (
    URL,
    USE_CLIENT_DEFAULT,
    Client,
    ConnectError,
    ConnectTimeout,
    ReadError,
    ReadTimeout,
    RemoteProtocolError,
    Request,
    Response,
    Timeout,
    TransportError,
    WriteError,
)
from httpx._client import UseClientDefault
from httpx._types import AuthTypes

from deker_server_adapters.cluster_config import Node, apply_config_of
from deker_server_adapters.consts import (
    BAD_GATEWAY,
    CONTENT_TOO_LARGE,
    EXCEPTION_CLASS_PARAM_NAME,
    LAST_MODIFIED_HEADER,
    LEADER_LOST_RETRY_AFTER,
    LEADER_PING_TIMEOUT,
    NON_LEADER_WRITE,
    PRECONDITION_FAILED,
    RATE_ERROR_MESSAGE,
    STATUS_OK,
    TIMEOUT,
    TIMEOUT_CAPPED_HEADER,
    TIMEOUT_HEADER,
    TOO_LARGE_ERROR_MESSAGE,
    TOO_MANY_REQUESTS,
)
from deker_server_adapters.errors import (
    DekerBaseRateLimitError,
    DekerClusterError,
    DekerDataPointsLimitError,
    DekerRateLimitError,
    InvalidConfigHash,
    server_body,
)
from deker_server_adapters.utils.version import get_api_version

logger = getLogger(__name__)

# a connection the server closed while the client kept it: the request is sent once more over a new one
DROPPED_CONNECTION_ERRORS = (ConnectError, ReadError, WriteError, RemoteProtocolError)
# the connection to the leader of a cluster was not made: the request did not reach the RAFT, it is safe to repeat
LEADER_NOT_REACHED_ERRORS = (ConnectError, ConnectTimeout)
# the answer of the leader of a cluster was lost after the request was sent: the RAFT may have applied it
LEADER_ANSWER_LOST_ERRORS = (ReadTimeout, ReadError, RemoteProtocolError)
# the methods safe to repeat: the server ends up in the same state whether it got the request once or twice
IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE"})


def rate_limit_err(response: Response, message: str, class_: type[DekerBaseRateLimitError]) -> None:
    """Raise an error with rate limit parameters.

    This function incapsulates logic of fetching rates from headers

    :param response: HttpxResponse object
    :param message: Message of the exception
    :param class_: Class (Type) of the exception
    :raises DekerBaseRateLimitError: always, the given class with the limits from the ``RateLimit-*`` headers
    """
    limit = response.headers.get("RateLimit-Limit")
    remaining = response.headers.get("RateLimit-Remaining")
    reset = response.headers.get("RateLimit-Reset")

    raise class_(
        message=message,
        limit=int(limit) if limit else None,
        remaining=int(remaining) if remaining else None,
        reset=int(reset) if reset else None,
    )


class HttpxClient(Client):
    """The http client of the adapters: an ``httpx.Client`` that follows the cluster and translates its errors.

    A response saying the cluster config changed is applied and the request repeated; a write sent to a
    non-leader node is repeated on the leader; the rate limit answers become Deker errors.
    """

    ctx: CTX
    cluster_mode: bool = False

    def _send_built(
        self,
        request: Request,
        stream: bool,
        auth: AuthTypes | UseClientDefault | None,
        follow_redirects: bool | UseClientDefault,
    ) -> Response:
        """Send a built request; the body of a failed response is read even when streaming was asked.

        A timeout the server cut down to its limit is logged as a warning, with the seconds asked and applied.

        :param request: the request
        :param stream: do not read the body of a ``200`` response
        :param auth: the auth of this request, the client's by default
        :param follow_redirects: whether to follow redirects, the client's choice by default
        :returns: server response
        """
        response = self.send(request, stream=stream, auth=auth, follow_redirects=follow_redirects)
        capped = response.headers.get(TIMEOUT_CAPPED_HEADER)
        if capped is not None:
            logger.warning(
                "The server cut the timeout of %s %s down: %s s asked, %s s applied",
                request.method,
                request.url.path,
                capped,
                response.headers.get(TIMEOUT_HEADER),
            )
        if stream and response.status_code != STATUS_OK:
            response.read()
        return response

    def _send(self, *args: Any, stream: bool, **kwargs: Any) -> Response:
        r"""Send a request, leaving the body of a successful response unread when ``stream`` is set.

        Any other response is read in full at once, so error handling and node fallback
        never meet an unread body. An idempotent request whose connection the server dropped
        is sent once more over a new connection.

        :param \*args: arguments to request
        :param stream: do not read the body of a ``200`` response
        :param \**kwargs: keyword arguments to request
        :returns: server response
        """
        auth = kwargs.pop("auth", USE_CLIENT_DEFAULT)
        follow_redirects = kwargs.pop("follow_redirects", USE_CLIENT_DEFAULT)
        request = self.build_request(*args, **kwargs)
        try:
            return self._send_built(request, stream, auth, follow_redirects)
        except DROPPED_CONNECTION_ERRORS as e:
            if request.method not in IDEMPOTENT_METHODS:
                raise
            logger.warning(
                "Connection to %s dropped on %s %s, the request is repeated once: %s",
                request.url.host,
                request.method,
                request.url.path,
                e,
            )
            return self._send_built(request, stream, auth, follow_redirects)

    def _read_config_from_raft(self, lost: Node, token: AbstractToken) -> bool:
        """Read the cluster config from ``/ping`` of the other nodes of the RAFT and apply it, as a 412 or a 421 is.

        The nodes of the RAFT of the config of the client but the lost leader are asked one by one, in the order of
        the config, each for ``LEADER_PING_TIMEOUT`` seconds; the first ``200`` with a complete cluster config is
        applied, and its ``last-modified`` header becomes the hash of the config of the client. A node that does not
        answer, answers anything else (a ``503`` of a cluster without a leader) or sends no complete config passes
        the ping to the next one. The token is checked before every ping.

        :param lost: the leader the client lost
        :param token: token of the operation the request to the leader belongs to
        :returns: whether a config was applied
        :raises TokenCancelledError: if the token is cancelled before a ping is sent
        """
        for node in self.ctx.extra["cluster_config"].raft:
            if node.id == lost.id:
                continue
            check(token)
            try:
                response = self._send(
                    "GET",
                    f"{node.url.raw_url}/{get_api_version()}/ping",
                    stream=False,
                    timeout=Timeout(LEADER_PING_TIMEOUT),
                )
            except TransportError as e:
                logger.warning("The node %s did not answer the ping for the leader: %s", node.url.raw_url, e)
                continue
            if response.status_code != STATUS_OK:
                logger.warning(
                    "The node %s answered the ping for the leader with status %s",
                    node.url.raw_url,
                    response.status_code,
                )
                continue
            try:
                apply_config_of(response, self.ctx)
            except DekerClusterError as e:
                logger.warning("The node %s sent no cluster config the client can use: %s", node.url.raw_url, e)
                continue
            if LAST_MODIFIED_HEADER in response.headers:
                self.headers.update({LAST_MODIFIED_HEADER: response.headers[LAST_MODIFIED_HEADER]})
            return True
        return False

    def _leader_not_reached(
        self, response: Response | SentinelType, reason: str, token: AbstractToken
    ) -> DekerClusterError:
        """Read the cluster config again after the leader did not get the request, and make the error of the request.

        :param response: the answer of the gateway of the leader; not given - the connection was not made
        :param reason: why the leader did not get the request, for the message
        :param token: token of the operation the request belongs to, checked before every ping
        :returns: ``DekerClusterError`` with ``retry_after``: the request did not reach the RAFT, it is safe to repeat
        :raises TokenCancelledError: if the token is cancelled before a ping is sent
        """
        lost = self.ctx.extra["cluster_config"].leader
        found = self._read_config_from_raft(lost, token)
        leader = self.ctx.extra["cluster_config"].leader
        if not found:
            state = "no other node of the RAFT told the config of the cluster"
        elif leader.id == lost.id:
            state = "the cluster still names it the leader"
        else:
            state = f"the new leader is {leader.url.raw_url}"
        logger.error(
            "The leader %s was not reached (%s), %s; the request is refused, retry after %s s",
            lost.url.raw_url,
            reason,
            state,
            LEADER_LOST_RETRY_AFTER,
        )
        message = f"The leader {lost.url.raw_url} was not reached ({reason}), {state}; the request is safe to repeat"
        return DekerClusterError(response, message, retry_after=LEADER_LOST_RETRY_AFTER)

    def _leader_answer_lost(self, reason: str, token: AbstractToken) -> None:
        """Read the cluster config again after the answer of the leader was lost, so the next request finds the leader.

        The request may be applied: the caller gets its answer or its error as it is. A cancelled operation reads
        nothing: the next request to the lost leader reads the config.

        :param reason: how the answer was lost, for the log
        :param token: token of the operation the request belongs to, checked before every ping
        """
        lost = self.ctx.extra["cluster_config"].leader
        try:
            found = self._read_config_from_raft(lost, token)
        except TokenCancelledError:
            logger.warning(
                "The answer of the leader %s was lost (%s), the request may be applied; the operation is cancelled, "
                "the config of the cluster is not read again",
                lost.url.raw_url,
                reason,
            )
            return
        leader = (
            self.ctx.extra["cluster_config"].leader.url.raw_url
            if found
            else "unknown, no other node of the RAFT told the config of the cluster"
        )
        logger.warning(
            "The answer of the leader %s was lost (%s), the request may be applied; the leader now: %s",
            lost.url.raw_url,
            reason,
            leader,
        )

    def _answer(self, *args: Any, retry_on_hash_failure: bool, stream: bool, **kwargs: Any) -> Response:
        r"""Send a request, follow the changes of the cluster config and translate the rate errors.

        :param \*args: arguments to request
        :param retry_on_hash_failure: If we should retry on invalid hash
        :param stream: leave the body of a successful response unread, to be consumed by the caller
        :param \**kwargs: keyword arguments to request
        :returns: server response
        :raises InvalidConfigHash: if the cluster config changed and the request is not to be retried
        :raises DekerClusterError: if a 412 or a 421 does not carry a complete cluster config
        :raises DekerRateLimitError: if the server answered 429
        :raises DekerDataPointsLimitError: if the server refused the request as too large
        """
        response = self._send(*args, stream=stream, **kwargs)
        if response.status_code == PRECONDITION_FAILED:
            apply_config_of(response, self.ctx)
            if LAST_MODIFIED_HEADER in response.headers:
                self.headers.update({LAST_MODIFIED_HEADER: response.headers[LAST_MODIFIED_HEADER]})
            if retry_on_hash_failure:
                response = self._send(*args, stream=stream, **kwargs)
            else:
                raise InvalidConfigHash("Cluster hash conflict")

        if response.status_code == TOO_MANY_REQUESTS:
            rate_limit_err(response=response, message=RATE_ERROR_MESSAGE, class_=DekerRateLimitError)
        elif (
            response.status_code == CONTENT_TOO_LARGE
            and server_body(response).get(EXCEPTION_CLASS_PARAM_NAME) != DekerMemoryError.__name__
        ):
            rate_limit_err(response=response, message=TOO_LARGE_ERROR_MESSAGE, class_=DekerDataPointsLimitError)

        if response.status_code == NON_LEADER_WRITE:
            apply_config_of(response, self.ctx)
            return self._send(*args, stream=stream, **kwargs)

        return response

    def request(
        self,
        method: str,
        url: URL | str,
        *args: Any,
        retry_on_hash_failure: bool = False,
        stream: bool = False,
        token: AbstractToken | SentinelType = Sentinel,
        **kwargs: Any,
    ) -> Response:
        r"""Override httpx method to handle rate errors and to follow the leader of a cluster.

        In a cluster a request by a path goes to the leader, the base url of the client; a request by the address of
        a node is sent as it is. When the leader did not get the request (its gateway answered ``502``, the connection
        was not made) the request did not reach the RAFT: the cluster config is read again from the other nodes of the
        RAFT and ``DekerClusterError`` with ``retry_after`` is raised, so the caller repeats the request, to the new
        leader. When the answer of the leader was lost (``504``, the read timed out, the connection was dropped after
        the request was sent) the RAFT may have applied the request: the cluster config is read again too, and the
        answer or the error goes to the caller as it is.

        :param method: HTTP method
        :param url: a path, for the single server or the leader of a cluster, or the address of a node
        :param \*args: arguments to request
        :param retry_on_hash_failure: If we should retry on invalid hash
        :param stream: leave the body of a successful response unread, to be consumed by the caller
        :param token: token of the operation the request belongs to, checked before every ping for the leader; not
            given - nothing to check
        :param \**kwargs: keyword arguments to request
        :returns: server response
        :raises InvalidConfigHash: if the cluster config changed and the request is not to be retried
        :raises DekerClusterError: if a 412 or a 421 does not carry a complete cluster config; if the leader of a
            cluster did not get the request, with ``retry_after``
        :raises DekerRateLimitError: if the server answered 429
        :raises DekerDataPointsLimitError: if the server refused the request as too large
        :raises TokenCancelledError: if the leader of a cluster did not get the request and the token is cancelled
            before a ping is sent
        """
        if not (self.cluster_mode and URL(url).is_relative_url):
            return self._answer(
                method, url, *args, retry_on_hash_failure=retry_on_hash_failure, stream=stream, **kwargs
            )
        operation_token = DefaultToken() if is_sentinel(token) else token
        try:
            response = self._answer(
                method, url, *args, retry_on_hash_failure=retry_on_hash_failure, stream=stream, **kwargs
            )
        except LEADER_NOT_REACHED_ERRORS as e:
            raise self._leader_not_reached(Sentinel, f"{type(e).__name__}: {e}", operation_token) from e
        except LEADER_ANSWER_LOST_ERRORS as e:
            self._leader_answer_lost(f"{type(e).__name__}: {e}", operation_token)
            raise
        if response.status_code == BAD_GATEWAY:
            raise self._leader_not_reached(response, f"status {BAD_GATEWAY}", operation_token)
        if response.status_code == TIMEOUT:
            self._leader_answer_lost(f"status {TIMEOUT}", operation_token)
        return response
