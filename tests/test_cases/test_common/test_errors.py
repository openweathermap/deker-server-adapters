import copy
import inspect
import pickle

import httpx
import pytest

from deker.errors import (
    DekerArrayError,
    DekerBaseApplicationError,
    DekerExceptionGroup,
    DekerLockError,
    DekerVSubsetError,
)

from tests.conftest import ERROR_BODIES

from deker_server_adapters import errors as errors_module
from deker_server_adapters import retry_after
from deker_server_adapters.errors import (
    DekerBaseRateLimitError,
    DekerClusterError,
    DekerDataPointsLimitError,
    DekerRateLimitError,
    DekerServerError,
    DekerTimeoutServer,
    FilteringByIdInClusterIsForbidden,
    HashRingError,
    HealthcheckError,
    InvalidConfigHash,
    server_body,
)


def test_message_from_a_dict_response():
    """A config dict can play the role of the response (DekerClusterError does that)."""
    error = DekerServerError({"mode": "single"}, "Wrong config")
    assert str(error) == "Wrong config \nResponse: status=None, message={'mode': 'single'}"


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param({"message": "Just a message"}, "Just a message", id="message"),
        pytest.param({}, "", id="nothing"),
    ],
)
def test_message_without_response(kwargs: dict, message: str):
    assert str(DekerServerError(**kwargs)) == message


@pytest.mark.parametrize(("body", "text", "shown"), ERROR_BODIES)
@pytest.mark.parametrize("status", [404, 500])
def test_message_from_the_body_of_a_response(body: bytes, text: str, shown: str, status: int):
    """The JSON of the body, or its bytes when it is not JSON, not UTF-8 or empty; the error is built, never fails."""
    error = DekerServerError(httpx.Response(status, content=body), "Couldn't read")
    assert str(error) == f"Couldn't read \nResponse: status={status}, message={shown}"
    assert error.__context__ is None


@pytest.mark.parametrize(
    ("body", "shown"),
    [
        pytest.param(b"\x80" * 100, repr(b"\x80" * 100), id="100-bytes-shown-whole"),
        pytest.param(b"\x80" * 101, repr(b"\x80" * 100) + "...", id="101-bytes-cut"),
        pytest.param(b"a" * 101, repr(b"a" * 100) + "...", id="101-utf-8-bytes-cut"),
    ],
)
def test_a_long_body_that_is_not_json_is_cut(body: bytes, shown: str):
    """Only the first MAX_ERROR_TEXT_SIZE bytes of a body that is not JSON are shown, as bytes, then three dots."""
    assert str(DekerServerError(httpx.Response(500, content=body), "m")) == f"m \nResponse: status=500, message={shown}"


@pytest.mark.parametrize(
    ("content", "body"),
    [
        pytest.param(
            b'{"message": "m", "parameters": ["array_id"]}', {"message": "m", "parameters": ["array_id"]}, id="object"
        ),
        pytest.param(b"{}", {}, id="empty-object"),
        pytest.param(b'["m"]', {}, id="a-json-list"),
        pytest.param(b'"m"', {}, id="a-json-string"),
        pytest.param(b"null", {}, id="json-null"),
        pytest.param(b"m", {}, id="not-json"),
        pytest.param(b"\x80m", {}, id="not-utf-8"),
        pytest.param(b"", {}, id="empty"),
    ],
)
@pytest.mark.parametrize("status", [200, 404, 412])
def test_server_body_is_the_json_object_of_the_answer(content: bytes, body: dict, status: int):
    """The JSON object of the body; an empty one for any other body, which never raises."""
    assert server_body(httpx.Response(status, content=content)) == body


UNAVAILABLE = httpx.Response(503, json={"message": "Cluster is rebalancing, try again later"})

ADAPTER_ERRORS = [
    pytest.param(
        DekerServerError(httpx.Response(500, json={"message": "failed"}), "Couldn't read"), id="server-response"
    ),
    pytest.param(DekerServerError(httpx.Response(500, content=b"\x80" * 101), "Couldn't read"), id="server-not-json"),
    pytest.param(DekerServerError({"mode": "single"}, "Wrong config"), id="server-config-dict"),
    pytest.param(DekerServerError(message="No DEKER server answered"), id="server-message"),
    pytest.param(DekerServerError(), id="server-nothing"),
    pytest.param(DekerTimeoutServer(message="Timeout on varray read"), id="timeout-server"),
    pytest.param(DekerClusterError(UNAVAILABLE, "Couldn't update array", retry_after=10), id="cluster-503"),
    pytest.param(DekerClusterError(message="No leader has been found"), id="cluster-message"),
    pytest.param(HealthcheckError(message="unhealthy"), id="healthcheck"),
    pytest.param(DekerBaseRateLimitError("limited"), id="base-rate-limit"),
    pytest.param(DekerRateLimitError("rate", limit=10, remaining=0, reset=5), id="rate-limit"),
    pytest.param(DekerDataPointsLimitError("too large", 1, 2, 3), id="data-points-limit"),
    pytest.param(FilteringByIdInClusterIsForbidden(), id="filtering-by-id"),
    pytest.param(HashRingError("no nodes"), id="hash-ring"),
    pytest.param(InvalidConfigHash("Cluster hash conflict"), id="config-hash"),
]


@pytest.mark.parametrize("error", ADAPTER_ERRORS)
def test_every_error_of_the_adapters_survives_pickle_and_copy(error: Exception):
    """The errors cross the processes pickled: the class, the text, the args and every attribute come back."""
    for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
        assert type(twin) is type(error)
        assert str(twin) == str(error)
        assert twin.args == error.args
        assert vars(twin) == vars(error)
        assert getattr(twin, "retry_after", None) == getattr(error, "retry_after", None)
        assert getattr(twin, "message", None) == getattr(error, "message", None)


def test_every_class_of_errors_of_the_adapters_is_checked_on_pickle_and_copy():
    classes = {
        cls
        for _, cls in inspect.getmembers(errors_module, inspect.isclass)
        if issubclass(cls, BaseException) and cls.__module__ == errors_module.__name__
    }
    assert classes == {type(param.values[0]) for param in ADAPTER_ERRORS}


def test_a_response_is_not_kept_by_the_error_its_text_is():
    """The error keeps no response, so nothing of it is lost on pickle: its status and body are in the message."""
    error = DekerClusterError(UNAVAILABLE, "Couldn't update array", retry_after=10)
    assert set(vars(error)) == {"message", "retry_after"}
    twin = pickle.loads(pickle.dumps(error))
    assert str(twin) == (
        "Couldn't update array \nResponse: status=503, message={'message': 'Cluster is rebalancing, try again later'}"
    )


class ForeignRetryLater(Exception):
    """An error with seconds to wait that is not an error of the adapters."""

    def __init__(self, text: str, seconds: int) -> None:
        self.retry_after = seconds
        super().__init__(text)


class RetryLaterOfDeker(DekerBaseApplicationError):
    """An error of DEKER with seconds to wait that is not ``DekerClusterError``."""

    retry_after = 10


def refusal(seconds: object, text: str = "busy") -> DekerClusterError:
    """A refusal of the server, as the adapters raise it for a 503.

    :param seconds: its ``retry_after``
    :param text: its message
    :returns: the refusal
    """
    return DekerClusterError(message=text, retry_after=seconds)


def group(*errors: Exception) -> DekerVSubsetError:
    """A group of DEKER for a VArray write whose Arrays failed with the errors.

    :param errors: the errors of the Arrays
    :returns: the group
    """
    return DekerVSubsetError("written partly", [repr(error) for error in errors], errors=errors)


def test_retry_after_is_exported_by_the_package():
    assert retry_after is errors_module.retry_after


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(refusal(1), 1, id="refusal-one-second"),
        pytest.param(refusal(10), 10, id="refusal-ten-seconds"),
        pytest.param(
            DekerClusterError(UNAVAILABLE, "Couldn't update array", retry_after=10), 10, id="refusal-of-a-503"
        ),
        pytest.param(refusal(None), None, id="refusal-without-seconds"),
        pytest.param(refusal(0), None, id="refusal-zero"),
        pytest.param(refusal(-1), None, id="refusal-negative"),
        pytest.param(refusal("10"), None, id="refusal-string"),
        pytest.param(refusal(1.5), None, id="refusal-float"),
        pytest.param(refusal(True), None, id="refusal-bool"),
        pytest.param(group(refusal(10)), 10, id="group-of-one-refusal"),
        pytest.param(group(refusal(5), refusal(10), refusal(1)), 10, id="group-the-longest"),
        pytest.param(group(refusal(7), refusal(7)), 7, id="group-equal-waits"),
        pytest.param(
            DekerVSubsetError("VArray(x)[:] is written partly: 1 of 8 Arrays failed", []), None, id="group-of-a-409"
        ),
        pytest.param(group(refusal(10), OSError("disk full")), None, id="group-refusal-and-another-failure"),
        pytest.param(group(DekerLockError("held"), refusal(10)), None, id="group-lock-and-refusal"),
        pytest.param(group(refusal(10), refusal(None)), None, id="group-refusal-without-seconds"),
        pytest.param(group(refusal(10), refusal(0)), None, id="group-refusal-zero"),
        pytest.param(group(refusal(10), refusal(True)), None, id="group-refusal-bool"),
        pytest.param(group(refusal(10), ForeignRetryLater("busy", 10)), None, id="group-foreign-with-seconds"),
        pytest.param(group(refusal(10), group(refusal(10))), None, id="group-in-a-group"),
        pytest.param(
            DekerExceptionGroup("not a VSubset", ["refused"], errors=(refusal(10),)), None, id="another-group-of-deker"
        ),
        pytest.param(DekerLockError("held", errors=(refusal(10),)), None, id="lock-error-of-a-varray-write"),
        pytest.param(DekerLockError("held"), None, id="lock-error"),
        pytest.param(DekerServerError(message="failed"), None, id="another-error-of-the-server"),
        pytest.param(RetryLaterOfDeker("busy"), None, id="of-deker-with-seconds-not-a-refusal"),
        pytest.param(DekerArrayError("bad"), None, id="another-error-of-deker"),
        pytest.param(ForeignRetryLater("busy", 10), None, id="not-of-deker-with-seconds"),
        pytest.param(OSError("disk full"), None, id="not-of-deker"),
    ],
)
def test_retry_after_of_an_error(error: Exception, expected: int | None):
    """The seconds of a refusal for the moment, or of a VArray write whose every failed Array was refused so."""
    assert retry_after(error) == expected
