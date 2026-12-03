from typing import Any

from deker.errors import DekerBaseApplicationError, DekerVSubsetError
from deker_tools.typings import Sentinel, SentinelType, is_sentinel
from httpx import Response, ResponseNotRead


def server_body(response: Response) -> dict[str, Any]:
    """Parse the JSON object of a response of the server, never failing on the body.

    The adapters and the http client read the fields of an answer of the server with it: the ``message``, the
    ``parameters``, the ``class`` of an error, the cluster config.

    :param response: the response
    :returns: the object; empty when the body is not JSON, not UTF-8, or not a JSON object
    """
    try:
        body = response.json()
    except ValueError:  # JSONDecodeError and UnicodeDecodeError are both ValueError
        return {}
    return body if isinstance(body, dict) else {}


class DekerServerError(DekerBaseApplicationError):
    """Any non-convertable-to-exception status (like 500)."""

    MAX_ERROR_TEXT_SIZE = 100

    def _make_response_from_response(
        self,
        response: Response | dict,
        message: str,
    ) -> str:
        """Make an Exception message based on response and provided text.

        :param response: Response from deker server
        :param message: Provided message
        :returns: exception message with the response status and server message
        """
        status: int | None = None
        server_message: dict | str
        if isinstance(response, dict):
            server_message = response
        else:
            status = response.status_code
            try:
                server_message = response.json()
            except ValueError:  # not JSON or not UTF-8: JSONDecodeError and UnicodeDecodeError are both ValueError
                suffix = "..." if len(response.content) > self.MAX_ERROR_TEXT_SIZE else ""
                server_message = f"{response.content[: self.MAX_ERROR_TEXT_SIZE]!r}{suffix}"
            except ResponseNotRead:
                server_message = "<streamed body, not read>"

        return f"{message} \nResponse: {status=}, message={server_message}"

    def __init__(
        self,
        response: Response | dict | SentinelType = Sentinel,
        message: str = "",
    ) -> None:
        """Build the error from the response of the server and what the adapter was doing.

        :param response: the response of the server, or the config dict it sent; not given - no server answered
        :param message: what the adapter was doing
        """
        if is_sentinel(response):
            self.message = message
        else:
            self.message = self._make_response_from_response(response, message)
        super().__init__(self.message)

    def __reduce__(self) -> tuple[Any, ...]:
        """Make the error again for ``pickle`` and ``copy``: from its message, without a response, then its attributes.

        The error keeps no response, only the message made of it (the status and the body of the answer are in
        it), so it is made again with ``Sentinel`` for the response and its message, which the message keeps as it
        is; then its attributes (the message, ``retry_after``) are put back. The default of the
        exceptions would pass the message as the response and fail.

        :returns: the class, the arguments of its constructor and the attributes of the error
        """
        return type(self), (Sentinel, self.message), dict(self.__dict__)


class DekerTimeoutServer(DekerServerError):
    """If we hit timeout on server."""


class DekerBaseRateLimitError(DekerBaseApplicationError):
    """If we exceed request limit or number of data points is too large."""

    limit: int | None
    remaining: int | None
    reset: int | None

    def __init__(self, message: str, limit: int | None = None, remaining: int | None = None, reset: int | None = None):
        self.limit = limit
        self.remaining = remaining
        self.reset = reset
        self.message = message
        super().__init__(message)


class DekerRateLimitError(DekerBaseRateLimitError):
    """If we exceed request limit."""


class DekerDataPointsLimitError(DekerBaseRateLimitError):
    """If number of data points is too large."""


class DekerClusterError(DekerServerError):
    """The cluster or a node cannot take the request at the moment: a 503 of the server, or a config it cannot use.

    ``retry_after`` holds the seconds the server asked to wait before a retry (its ``Retry-After`` header),
    ``None`` when it said nothing. The adapters never retry on their own: the caller decides.
    """

    retry_after: int | None

    def __init__(
        self,
        response: Response | dict | SentinelType = Sentinel,
        message: str = "",
        retry_after: int | None = None,
    ) -> None:
        """Build the error from the response of the server and the seconds it asked to wait.

        :param response: the response of the server, or the config dict it sent; not given - no server answered
        :param message: what the adapter was doing
        :param retry_after: seconds of the ``Retry-After`` header, ``None`` when the server said nothing
        """
        self.retry_after = retry_after
        super().__init__(response, message)


class HealthcheckError(DekerServerError):
    """If f there is  problem with healthcheck."""


class FilteringByIdInClusterIsForbidden(DekerBaseApplicationError):
    """If we try to filter by in in collection with primary attributes (in cluster)."""

    message = (
        "Collection has primary attributes in the schema."
        "Filtering by ID is not allowed. Use filtering by primary attributes."
    )


class HashRingError(DekerBaseApplicationError):
    """If there is a problem with HashRing."""


class InvalidConfigHash(DekerBaseApplicationError):
    """If config was updated."""


def _seconds_of_refusal(error: BaseException) -> int | None:
    """Give the seconds of a refusal of the server for the moment.

    :param error: an error
    :returns: ``retry_after`` of ``DekerClusterError`` when it is a positive whole number (not ``True``); else ``None``
    """
    if not isinstance(error, DekerClusterError):
        return None
    seconds = error.retry_after
    if isinstance(seconds, int) and not isinstance(seconds, bool) and seconds > 0:
        return seconds
    return None


def retry_after(error: BaseException) -> int | None:
    """Give the seconds to wait before repeating an operation the server refused for the moment, or ``None``.

    The server answers ``503`` with ``Retry-After`` when it cannot take a request now: the adapters raise
    ``DekerClusterError`` with ``retry_after``. A write of a subset of a VArray goes Array by Array, and DEKER
    gathers the errors of the failed Arrays into ``DekerVSubsetError``: when every one of them is such a refusal,
    the write is repeated after the longest wait.

    :param error: the error an operation raised
    :returns: ``retry_after`` of ``DekerClusterError`` when it is a positive whole number; for ``DekerVSubsetError``
        whose ``errors`` are all such refusals, the longest of them; ``None`` for anything else, which is not to be
        repeated as it is: an error without the seconds, a group without the errors or with other errors in it
    """
    if isinstance(error, DekerClusterError):
        return _seconds_of_refusal(error)
    if not isinstance(error, DekerVSubsetError) or not error.errors:
        return None
    waits = [_seconds_of_refusal(inner) for inner in error.errors]
    longest = 0
    for wait in waits:
        if wait is None:
            return None
        longest = max(longest, wait)
    return longest
