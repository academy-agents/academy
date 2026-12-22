"""Tests for `Message.body_type` and `log_extra()` message-type reporting.

Regression coverage for academy-agents/academy#341: messages lazily
held as `dict` after JSON/bytes deserialization used to log their
body type as `'dict'` instead of the real class name.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from academy.identifier import AgentId
from academy.message import ActionRequest
from academy.message import CancelRequest
from academy.message import Message
from academy.message import PingRequest
from academy.message import ShutdownRequest
from academy.message import SuccessResponse
from academy.serialize import SerializationStrategy

REQUEST_BODIES = (
    PingRequest(),
    CancelRequest(target_tag=uuid.uuid4()),
    ShutdownRequest(),
    ActionRequest(
        serialization=SerializationStrategy.PICKLE,
        action='noop',
        pargs=(1,),
        kargs={'x': 2},
    ),
)


def _make(body: Any) -> Message[Any]:
    return Message.create(
        src=AgentId.new(),
        dest=AgentId.new(),
        body=body,
        tag=uuid.uuid4(),
    )


@pytest.mark.parametrize('body', REQUEST_BODIES)
def test_log_extra_message_type_from_validate_json(body: Any) -> None:
    # Public-API bug witness: the issue reproduces purely via the
    # supported deserialization path and the documented log_extra()
    # surface, so this test fails on unmodified main with
    # 'dict' != '<ClassName>' and passes after the fix.
    message = _make(body)
    jsoned = message.model_dump_json()
    recreated: Message[Any] = Message.model_validate_json(jsoned)

    assert isinstance(recreated.body, dict)
    extra = recreated.log_extra()
    assert extra['academy.message_type'] == type(body).__name__
    # Body is still lazily held as a dict; the fix must not force
    # deserialization.
    assert isinstance(recreated.body, dict)


@pytest.mark.parametrize('body', REQUEST_BODIES)
def test_log_extra_message_type_from_model_deserialize(body: Any) -> None:
    message = _make(body)
    raw = message.model_serialize()
    recreated: Message[Any] = Message.model_deserialize(raw)

    assert isinstance(recreated.body, dict)
    extra = recreated.log_extra()
    assert extra['academy.message_type'] == type(body).__name__
    assert isinstance(recreated.body, dict)


def test_log_extra_message_type_lazy_response() -> None:
    request = _make(PingRequest())
    response: Message[SuccessResponse] = request.create_response(
        SuccessResponse(),
    )
    raw = response.model_serialize()
    recreated: Message[Any] = Message.model_deserialize(raw)

    assert isinstance(recreated.body, dict)
    assert recreated.log_extra()['academy.message_type'] == 'SuccessResponse'


@pytest.mark.parametrize('body', REQUEST_BODIES)
def test_body_type_matches_log_extra(body: Any) -> None:
    # body_type is the new public property backing the log fix.
    message = _make(body)
    raw = message.model_serialize()
    recreated: Message[Any] = Message.model_deserialize(raw)

    assert isinstance(recreated.body, dict)
    assert recreated.body_type == type(body).__name__


@pytest.mark.parametrize('body', REQUEST_BODIES)
def test_body_type_on_instantiated_message(body: Any) -> None:
    message = _make(body)
    assert isinstance(message.body, type(body))
    assert message.body_type == type(body).__name__


def test_body_type_unknown_kind_falls_back_without_raising() -> None:
    # Force body into an unknown-kind dict without going through
    # validation to simulate a malformed/forward-compat payload.
    message = _make(PingRequest())
    object.__setattr__(message, 'body', {'kind': 'unknown-kind'})

    assert message.body_type == 'dict'


def test_body_type_missing_kind_falls_back_without_raising() -> None:
    message = _make(PingRequest())
    object.__setattr__(message, 'body', {})

    assert message.body_type == 'dict'


def test_body_type_non_string_kind_falls_back() -> None:
    message = _make(PingRequest())
    object.__setattr__(message, 'body', {'kind': 42})

    assert message.body_type == 'dict'


def test_body_name_by_kind_covers_all_body_classes() -> None:
    # Imported lazily so the module imports on unmodified main for the
    # public-API regression tests above.
    from academy.message import _body_name_by_kind  # noqa: PLC0415

    mapping = _body_name_by_kind()

    expected = {
        'action-request': 'ActionRequest',
        'cancel-request': 'CancelRequest',
        'ping-request': 'PingRequest',
        'shutdown-request': 'ShutdownRequest',
        'action-response': 'ActionResponse',
        'academy-error-response': 'AcademyErrorResponse',
        'user-error-response': 'UserErrorResponse',
        'success-response': 'SuccessResponse',
    }

    assert mapping == expected
