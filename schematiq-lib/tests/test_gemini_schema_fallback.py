"""Gemini calls fall back to free-form JSON when the response schema is too complex."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from google.genai import errors

from schematiq.core.llm_backends import GeminiLLM, _is_schema_too_complex_error

_TOO_MANY_STATES = {
    "error": {
        "code": 400,
        "message": "The specified schema produces a constraint that has too many states for serving.",
        "status": "INVALID_ARGUMENT",
    }
}
_SCHEMA = {"type": "OBJECT", "properties": {"A": {"type": "STRING"}}}


def _ok_response(text='{"A": {"answer": "x", "excerpts": []}}'):
    candidate = SimpleNamespace(
        finish_reason=SimpleNamespace(name="STOP"),
        content=SimpleNamespace(parts=[SimpleNamespace(text=text)]),
    )
    return SimpleNamespace(candidates=[candidate], text=text, usage_metadata=None)


@pytest.fixture
def llm():
    backend = GeminiLLM(model="gemini-3.1-pro-preview", api_key="test-key")
    backend._client = MagicMock()
    return backend


def _schemas_sent(backend):
    return [c.kwargs["config"].response_schema for c in backend._client.models.generate_content.call_args_list]


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
def test_too_complex_schema_is_retried_without_it(llm, cached):
    llm._client.models.generate_content.side_effect = [
        errors.ClientError(400, _TOO_MANY_STATES),
        _ok_response(),
    ]
    if cached:
        out = llm.generate_with_cache("prompt", SimpleNamespace(name="cachedContents/x"), response_schema=_SCHEMA)
    else:
        out = llm.generate("prompt", response_schema=_SCHEMA)

    assert out.startswith('{"A"')
    sent = _schemas_sent(llm)
    assert sent[0] is not None and sent[1] is None


def test_other_400_errors_are_not_retried_without_schema(llm):
    llm._client.models.generate_content.side_effect = errors.ClientError(
        400, {"error": {"code": 400, "message": "Request contains an invalid argument.", "status": "INVALID_ARGUMENT"}}
    )
    with pytest.raises(errors.ClientError):
        llm.generate("prompt", response_schema=_SCHEMA)
    assert llm._client.models.generate_content.call_count == 1


def test_is_schema_too_complex_error():
    assert _is_schema_too_complex_error(errors.ClientError(400, _TOO_MANY_STATES))
    assert not _is_schema_too_complex_error(ValueError("too many states"))
