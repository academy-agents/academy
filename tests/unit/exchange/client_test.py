from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncGenerator
from typing import Any
from unittest import mock

import pytest
import pytest_asyncio

from academy.debug import set_academy_debug
from academy.exception import BadEntityIdError
from academy.exception import IncompatibleNetworkProtocolError
from academy.exchange import ExchangeFactory
from academy.exchange import UserExchangeClient
from academy.exchange.client import ExchangeClient
from academy.exchange.client_config import ExchangeClientConfig
from academy.exchange.local import LocalExchangeFactory
from academy.exchange.mailbox_status import MailboxStatus
from academy.handle import Handle
from academy.identifier import AgentId
from academy.identifier import UserId
from academy.message import ErrorResponse
from academy.message import Message
from academy.message import PingRequest
from academy.message import Request
from academy.message import SuccessResponse
from testing.agents import EmptyAgent
from testing.constant import TEST_HEARTBEAT_INTERVAL
from testing.constant import TEST_HEARTBEAT_STALE
from testing.constant import TEST_SLEEP_INTERVAL
from testing.constant import TEST_WAIT_TIMEOUT
from testing.fixture import EXCHANGE_FACTORY_TYPES


@pytest_asyncio.fixture(params=EXCHANGE_FACTORY_TYPES)
async def factory(
    request,
    get_factory,
) -> AsyncGenerator[ExchangeFactory[Any]]:
    return get_factory(request.param)


@pytest_asyncio.fixture(params=EXCHANGE_FACTORY_TYPES)
async def client(
    request,
    get_factory,
) -> AsyncGenerator[ExchangeFactory[Any]]:
    factory = get_factory(request.param)
    client = await factory.create_user_client(start_listener=False)
    try:
        yield client
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_create_user_client(factory: ExchangeFactory[Any]) -> None:
    async with await factory.create_user_client(
        start_listener=False,
    ) as client:
        assert isinstance(repr(client), str)
        assert isinstance(str(client), str)


async def _request_handler(_: Any) -> None:  # pragma: no cover
    pass


@pytest.mark.asyncio
async def test_create_agent_client(factory: ExchangeFactory[Any]) -> None:
    async with await factory.create_user_client(
        start_listener=False,
    ) as client:
        registration = await client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _request_handler,
        ) as agent_client:
            assert isinstance(repr(agent_client), str)
            assert isinstance(str(agent_client), str)
            await agent_client.close()  # Idempotent check
        await client.close()  # Idempotent check


@pytest.mark.asyncio
async def test_create_agent_client_unregistered(
    factory: ExchangeFactory[Any],
) -> None:
    async with await factory.create_user_client(
        start_listener=False,
    ) as client:
        registration = await client.register_agent(EmptyAgent)
        registration.agent_id = AgentId.new()
        with pytest.raises(BadEntityIdError):
            await factory.create_agent_client(registration, _request_handler)


@pytest.mark.asyncio
async def test_register_agents(
    client: UserExchangeClient[Any],
) -> None:
    registrations = await client.register_agents(
        [(EmptyAgent, None), (EmptyAgent, 'named')],
    )
    assert len(registrations) == 2  # noqa: PLR2004
    for reg in registrations:
        status = await client.status(reg.agent_id)
        assert status == MailboxStatus.INACTIVE


@pytest.mark.asyncio
async def test_register_agents_empty(
    client: UserExchangeClient[Any],
) -> None:
    registrations: list[Any] = await client.register_agents([])
    assert registrations == []


@pytest.mark.asyncio
async def test_register_agents_fallback_rolls_back(
    client: UserExchangeClient[Any],
) -> None:
    agent_1 = await client.register_agent(EmptyAgent)
    agent_2 = await client.register_agent(EmptyAgent)
    register = mock.AsyncMock(
        side_effect=[
            agent_1,
            agent_2,
            RuntimeError('injected register failure'),
        ],
    )
    terminate = mock.AsyncMock(
        side_effect=[None, RuntimeError('injected terminate failure')],
    )

    with (
        mock.patch.object(
            type(client._transport),
            'register_agents',
            None,
            create=True,
        ),
        mock.patch.object(client, 'register_agent', new=register),
        mock.patch.object(client, 'terminate', new=terminate),
        pytest.raises(
            RuntimeError,
            match='injected terminate failure',
        ) as exc_info,
    ):
        await client.register_agents([(EmptyAgent, None)] * 3)

    assert terminate.await_count == 2  # noqa: PLR2004
    assert isinstance(exc_info.value.__context__, RuntimeError)
    assert 'injected register failure' in str(exc_info.value.__context__)


@pytest.mark.asyncio
async def test_client_discover(client: UserExchangeClient[Any]) -> None:
    registration = await client.register_agent(EmptyAgent)
    assert await client.discover(EmptyAgent) == (registration.agent_id,)


@pytest.mark.asyncio
async def test_client_get_factory(client: UserExchangeClient[Any]) -> None:
    assert isinstance(client.factory(), ExchangeFactory)


@pytest.mark.asyncio
async def test_client_get_status(client: UserExchangeClient[Any]) -> None:
    uid = UserId.new()
    assert await client.status(uid) == MailboxStatus.MISSING
    registration = await client.register_agent(EmptyAgent)
    agent_id = registration.agent_id
    assert await client.status(agent_id) == MailboxStatus.INACTIVE
    await client.terminate(agent_id)
    assert await client.status(agent_id) == MailboxStatus.TERMINATED


@pytest.mark.asyncio
async def test_client_to_agent_message(factory: ExchangeFactory[Any]) -> None:
    received = asyncio.Event()

    async def _handler(_: Message[Request]) -> None:
        received.set()

    async with await factory.create_user_client(
        start_listener=False,
    ) as user_client:
        registration = await user_client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _handler,
        ) as agent_client:
            task = asyncio.Task(agent_client._listen_for_messages())

            message = Message.create(
                src=user_client.client_id,
                dest=agent_client.client_id,
                body=PingRequest(),
            )
            await user_client.send(message)

            await asyncio.wait_for(received.wait(), timeout=TEST_WAIT_TIMEOUT)

            await user_client.terminate(registration.agent_id)
            await task


@pytest.mark.asyncio
async def test_agent_handle_process_response(
    factory: ExchangeFactory[Any],
) -> None:
    async def _handler(_: Message[Request]) -> None:  # pragma: no cover
        pass

    async with await factory.create_user_client(
        start_listener=False,
    ) as user_client:
        registration = await user_client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _handler,
        ) as agent_client:
            handle: Handle[EmptyAgent] = Handle(AgentId.new())
            handle._register_with_exchange(agent_client)
            message = Message.create(
                src=user_client.client_id,
                dest=agent_client.client_id,
                body=SuccessResponse(),
                label=handle.handle_id,
            )

            with mock.patch.object(handle, '_process_response') as mocked:
                await agent_client._handle_message(message)

            mocked.assert_called()


@pytest.mark.asyncio
async def test_agent_handle_missing_warning_log(
    client: UserExchangeClient[Any],
    caplog,
) -> None:
    async def _handler(_: Message[Request]) -> None:  # pragma: no cover
        pass

    factory = client.factory()
    registration = await client.register_agent(EmptyAgent)
    agent_client = await factory.create_agent_client(registration, _handler)

    with caplog.at_level(logging.WARNING):
        message = Message.create(
            src=client.client_id,
            dest=agent_client.client_id,
            label=uuid.uuid4(),
            body=SuccessResponse(),
        )
        await agent_client._handle_message(message)
        assert 'no corresponding handle exists' in caplog.text

        caplog.clear()

        message = Message.create(
            src=agent_client.client_id,
            dest=client.client_id,
            label=uuid.uuid4(),
            body=SuccessResponse(),
        )
        await client._handle_message(message)
        assert 'no corresponding handle exists' in caplog.text

    await agent_client.close()


@pytest.mark.asyncio
async def test_client_reply_error_on_request(
    factory: ExchangeFactory[Any],
) -> None:
    async with await factory.create_user_client() as client:
        registration = await client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _request_handler,
        ) as agent_client:
            message = Message.create(
                src=agent_client.client_id,
                dest=client.client_id,
                body=PingRequest(),
            )
            await agent_client.send(message)
            response = await anext(
                agent_client._transport.listen(timeout=TEST_WAIT_TIMEOUT),
            )
            body = response.get_body()
            assert isinstance(body, ErrorResponse)
            assert isinstance(body.get_exception(), TypeError)


@pytest.mark.asyncio
async def test_user_client_reply_on_incompatible_protocol(
    factory: ExchangeFactory[Any],
) -> None:
    async with await factory.create_user_client() as client:
        registration = await client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _request_handler,
        ) as agent_client:
            message: Message[Any] = Message.model_validate(
                {
                    'header': {
                        'src': agent_client.client_id,
                        'dest': client.client_id,
                        'kind': 'request',
                        'tag': uuid.uuid4(),
                        'protocol_version': '1000.0.0',
                        'additional_header_info': 'test',
                    },
                    'body': {
                        'type': 'brand-new-type-of-request',
                        'with_arbitrary_info': '...',
                    },
                },
            )

            await agent_client.send(message)
            response = await anext(
                agent_client._transport.listen(timeout=TEST_WAIT_TIMEOUT),
            )
            body = response.get_body()
            assert isinstance(body, ErrorResponse)
            assert isinstance(
                body.get_exception(),
                IncompatibleNetworkProtocolError,
            )


@pytest.mark.asyncio
async def test_agent_client_reply_on_incompatible_protocol(
    factory: ExchangeFactory[Any],
) -> None:
    async with await factory.create_user_client(
        start_listener=False,
    ) as client:
        registration = await client.register_agent(EmptyAgent)
        async with await factory.create_agent_client(
            registration,
            _request_handler,
        ) as agent_client:
            message = Message.create(
                src=agent_client.client_id,
                dest=client.client_id,
                body=PingRequest(),
            )
            message.header = message.header.model_copy(
                update={'protocol_version': '1000.0.0'},
            )
            await agent_client._handle_message(message)

            await client.send(message)
            response = await anext(
                agent_client._transport.listen(timeout=TEST_WAIT_TIMEOUT),
            )
            body = response.get_body()
            assert isinstance(body, ErrorResponse)
            assert isinstance(
                body.get_exception(),
                IncompatibleNetworkProtocolError,
            )


def test_client_background_error(
    local_exchange_factory: LocalExchangeFactory,
) -> None:
    async def run():
        with mock.patch.object(
            ExchangeClient,
            '_listen_for_messages',
        ) as listener:
            listener.side_effect = Exception('Unexpected Exception')
            client = await local_exchange_factory.create_user_client()
            await client.status(client.client_id)

    set_academy_debug()
    with pytest.raises(SystemExit):
        asyncio.run(run())


@pytest.mark.asyncio
async def test_client_heartbeat_status(
    client: UserExchangeClient[Any],
) -> None:
    await asyncio.sleep(TEST_HEARTBEAT_INTERVAL)
    heartbeat = await client.heartbeat_status(client.client_id)
    assert heartbeat is not None
    start = time.time()
    await client._transport.update_heartbeat()

    heartbeat = await client.heartbeat_status(client.client_id)
    elapsed = time.time() - start
    assert heartbeat is not None
    assert heartbeat <= elapsed

    await client._stop_heartbeat()
    assert client._heartbeat_task is None


@pytest.mark.asyncio
async def test_heartbeat_status_bad_entity(
    client: UserExchangeClient[Any],
) -> None:
    uid = UserId.new()
    with pytest.raises(BadEntityIdError):
        await client.heartbeat_status(uid)


@pytest.mark.asyncio
async def test_heartbeat_continues_after_error() -> None:
    config = ExchangeClientConfig(heartbeat_interval=TEST_SLEEP_INTERVAL)
    factory = LocalExchangeFactory(config=config)
    async with await factory.create_user_client(
        start_listener=False,
    ) as client:
        with mock.patch.object(
            client._transport,
            'update_heartbeat',
            side_effect=OSError('Network is unreachable'),
        ) as update_heartbeat:
            await asyncio.sleep(3 * TEST_SLEEP_INTERVAL)
            assert update_heartbeat.await_count > 1


@pytest.mark.asyncio
async def test_client_exchange_config(client: UserExchangeClient[Any]) -> None:

    config = ExchangeClientConfig(
        heartbeat_interval=TEST_HEARTBEAT_INTERVAL,
        stale_heartbeat_threshold=TEST_HEARTBEAT_STALE,
    )

    factory = LocalExchangeFactory(config=config)

    client = await factory.create_user_client(start_listener=False)

    assert client.config.heartbeat_interval == TEST_HEARTBEAT_INTERVAL
    assert client.config.stale_heartbeat_threshold == TEST_HEARTBEAT_STALE

    await client.close()
