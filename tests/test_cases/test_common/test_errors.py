import httpx
import pytest

from tests.conftest import ERROR_BODIES

from deker_server_adapters.errors import DekerServerError, server_body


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
