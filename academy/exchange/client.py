from __future__ import annotations

import abc
import asyncio
import contextlib
import logging
import sys
import uuid
from collections.abc import Callable
from collections.abc import Coroutine
from contextvars import ContextVar
from types import TracebackType
from typing import Any
from typing import Generic
from typing import Self
from typing import TYPE_CHECKING
from typing import TypeAlias
from typing import TypeVar
from weakref import WeakValueDictionary

from academy.exception import BadEntityIdError
from academy.exception import MailboxTerminatedError
from academy.exchange.client_config import ExchangeClientConfig
from academy.exchange.mailbox_status import MailboxStatus
from academy.exchange.transport import AgentRegistration
from academy.exchange.transport import ExchangeTransportT
from academy.identifier import AgentId
from academy.identifier import EntityId
from academy.identifier import UserId
from academy.message import AcademyErrorResponse
from academy.message import check_version
from academy.message import ErrorCode
from academy.message import Message
from academy.message import RequestT_co
from academy.stats import AgentStats
from academy.task import spawn_guarded_background_task

if TYPE_CHECKING:
    from academy.agent import Agent
    from academy.agent import AgentT
    from academy.exchange.factory import ExchangeFactory
    from academy.handle import Handle
else:
    AgentT = TypeVar('AgentT')


logger = logging.getLogger(__name__)

RequestHandler: TypeAlias = Callable[
    [Message[RequestT_co]],
    Coroutine[None, None, None],
]
exchange_context: ContextVar[ExchangeClient[Any]] = ContextVar(
    'exchange_context',
)


class ExchangeClient(abc.ABC, Generic[ExchangeTransportT]):
    """Base exchange client.

    Warning:
        Exchange clients should only be created via
        [`ExchangeFactory.create_agent_client()`][academy.exchange.ExchangeFactory.create_agent_client]
        or
        [`ExchangeFactory.create_user_client()`][academy.exchange.ExchangeFactory.create_user_client]!

    Args:
        transport: Exchange transport bound to a mailbox.
    """

    def __init__(
        self,
        transport: ExchangeTransportT,
        config: ExchangeClientConfig,
    ) -> None:
        self._transport = transport
        self._handles: WeakValueDictionary[uuid.UUID, Handle[Any]] = (
            WeakValueDictionary()
        )
        self._close_lock = asyncio.Lock()
        self._closed = False
        self._heartbeat_task: asyncio.Task[None] | None = None
        self.config = config

    async def __aenter__(self) -> Self:
        self.exchange_context_token = exchange_context.set(self)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        exchange_context.reset(self.exchange_context_token)
        await self.close()

    def __repr__(self) -> str:
        return f'{type(self).__name__}({self.client_id!r})'

    def __str__(self) -> str:
        return f'{type(self).__name__}<{self.client_id}>'

    @property
    @abc.abstractmethod
    def client_id(self) -> EntityId:
        """Client ID as registered with the exchange."""
        ...

    @abc.abstractmethod
    async def close(self) -> None:
        """Close the transport."""
        ...

    async def discover(
        self,
        agent: type[Agent] | str,
        *,
        allow_subclasses: bool = True,
    ) -> tuple[AgentId[Any], ...]:
        """Discover peer agents with a given agent.

        Args:
            agent: Agent type of interest or qualified class name string
                (e.g. 'mypackage.MyAgent')

            allow_subclasses: Return agents implementing subclasses of the
                agent.

        Returns:
            Tuple of agent IDs implementing the agent.
        """
        return await self._transport.discover(
            agent,
            allow_subclasses=allow_subclasses,
        )

    def factory(self) -> ExchangeFactory[ExchangeTransportT]:
        """Get an exchange factory."""
        factory = self._transport.factory()
        factory.config = self.config
        return factory

    def register_handle(self, handle: Handle[AgentT]) -> None:
        """Register an existing handle to receive messages.

        Args:
            handle: Handle to register.
        """
        self._handles[handle.handle_id] = handle

    async def register_agent(
        self,
        agent: type[AgentT],
        *,
        name: str | None = None,
    ) -> AgentRegistration[AgentT]:
        """Register a new agent and associated mailbox with the exchange.

        Args:
            agent: Agent type of the agent.
            name: Optional display name for the agent.

        Returns:
            Agent registration info.
        """
        registration = await self._transport.register_agent(
            agent,
            name=name,
        )
        logger.info(
            'Registered %s in exchange',
            registration.agent_id,
            extra={'academy.agent_id': registration.agent_id},
        )
        return registration

    async def register_agents(
        self,
        agents: list[tuple[type[AgentT], str | None]],
    ) -> list[AgentRegistration[AgentT]]:
        """Register multiple agents, batching auth if supported.

        Falls back to sequential
        [`register_agent`][academy.exchange.client.ExchangeClient.register_agent]
        calls when the transport does not implement batch
        registration.

        Args:
            agents: List of (agent_type, name) pairs to register.

        Returns:
            List of agent registrations in input order.
        """
        batch_fn = getattr(self._transport, 'register_agents', None)
        if batch_fn is not None:
            registrations = await batch_fn(agents)
            for reg in registrations:
                logger.info(
                    'Registered %s in exchange',
                    reg.agent_id,
                    extra={'academy.agent_id': reg.agent_id},
                )
            return registrations

        # Sequential fallback
        registrations = []
        try:
            for agent, name in agents:
                registrations.append(
                    await self.register_agent(agent, name=name),
                )
        except Exception:
            await asyncio.gather(
                *(self.terminate(reg.agent_id) for reg in registrations),
            )
            raise
        return registrations

    async def send(self, message: Message[Any]) -> None:
        """Send a message to a mailbox.

        Args:
            message: Message to send.

        Raises:
            BadEntityIdError: If a mailbox for `message.dest` does not exist.
            MailboxTerminatedError: If the mailbox was closed.
        """
        await self._transport.send(message)
        logger.debug(
            'Sent %s to %s',
            type(message.body).__name__,
            message.dest,
            extra=message.log_extra(),
        )

    async def status(self, uid: EntityId) -> MailboxStatus:
        """Check the status of a mailbox in the exchange.

        Args:
            uid: Entity identifier of the mailbox to check.
        """
        stale_timeout = (
            self.config.heartbeat_interval
            * self.config.stale_heartbeat_threshold
        )
        try:
            hb_time = await self._transport.heartbeat_status(uid)
            if hb_time is not None and hb_time < stale_timeout:
                return MailboxStatus.ACTIVE

            return MailboxStatus.INACTIVE

        except BadEntityIdError:
            return MailboxStatus.MISSING
        except MailboxTerminatedError:
            return MailboxStatus.TERMINATED

    async def terminate(self, uid: EntityId) -> None:
        """Terminate a mailbox in the exchange.

        Terminating a mailbox means that the corresponding entity will no
        longer be able to receive messages.

        Note:
            This method is a no-op if the mailbox does not exist.

        Args:
            uid: Entity identifier of the mailbox to close.
        """
        await self._transport.terminate(uid)

    async def update_heartbeat(self) -> None:
        """Update the heartbeat timestamp for this transport's mailbox."""
        await self._transport.update_heartbeat()

    async def heartbeat_status(self, uid: EntityId) -> float | None:
        """Gets time since latest active timestamp for a specific mailbox.

        Args:
            uid: Entity identifier of the mailbox to check.

        Returns:
            Unix timestamp of the last heartbeat, or None if no heartbeat
            retrieved.

        """
        return await self._transport.heartbeat_status(uid)

    async def agent_stats(self, uid: EntityId) -> AgentStats:
        """Return live exchange-level metrics for an agent.

        Args:
            uid: Entity identifier of the agent mailbox.

        Returns:
            AgentStats with incoming, outgoing, completed, in_progress,
            and queued counts.
        """
        return await self._transport.agent_stats(uid)

    async def _listen_for_messages(self) -> None:
        # Transport listen does not necessarily wait on io and neither
        # does _handle_message. If we are persistently receiving messages,
        # this means the event loop might always be occupied by this task.
        # In python >= 3.12, we use the eager task factory to avoid this.
        # But before that, we need a sleep in this loop to yield the
        # scheduler.
        if sys.version_info >= (3, 12):  # pragma: >=3.12 cover
            loop = asyncio.get_event_loop()
            loop.set_task_factory(asyncio.eager_task_factory)

        with contextlib.suppress(
            asyncio.CancelledError,
            MailboxTerminatedError,
        ):
            async for message in self._transport.listen():
                logger.debug(
                    'Received %s from %s for %s',
                    type(message.body).__name__,
                    message.src,
                    self.client_id,
                    extra=message.log_extra(),
                )
                await self._handle_message(message)

                if sys.version_info < (3, 12):  # pragma: <3.12 cover
                    await asyncio.sleep(0)

    async def _heartbeat_loop(self) -> None:
        with contextlib.suppress(
            asyncio.CancelledError,
            MailboxTerminatedError,
        ):
            while True:
                try:
                    await self.update_heartbeat()
                except MailboxTerminatedError:
                    raise
                except Exception as e:
                    # Keep beating after an error (e.g., a network outage)
                    # so a live client is not reported as inactive for good.
                    logger.warning(
                        'Failed to update heartbeat for %s (%s: %s)',
                        self.client_id,
                        type(e).__name__,
                        e,
                        extra={'academy.mailbox_id': self.client_id},
                    )
                await asyncio.sleep(self.config.heartbeat_interval)

    def _start_heartbeat(self) -> None:
        self._heartbeat_task = spawn_guarded_background_task(
            self._heartbeat_loop(),
            name=f'heartbeat-loop-{self.client_id}',
        )

    async def _stop_heartbeat(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._heartbeat_task
            self._heartbeat_task = None

    @abc.abstractmethod
    async def _handle_message(self, message: Message[Any]) -> None: ...


class AgentExchangeClient(
    ExchangeClient[ExchangeTransportT],
    Generic[AgentT, ExchangeTransportT],
):
    """Agent exchange client.

    Warning:
        Agent exchange clients should only be created via
        [`ExchangeFactory.create_agent_client()`][academy.exchange.ExchangeFactory.create_agent_client]!

    Args:
        agent_id: Agent ID.
        transport: Exchange transport bound to `agent_id`.
        request_handler: Request handler of the agent that will be called
            for each message received to this agent's mailbox.
            start_listener: Start a message listener thread.
    """

    def __init__(
        self,
        agent_id: AgentId[AgentT],
        transport: ExchangeTransportT,
        request_handler: RequestHandler[RequestT_co],
        *,
        config: ExchangeClientConfig | None = None,
    ) -> None:
        super().__init__(
            transport,
            config or ExchangeClientConfig(),
        )
        self._agent_id = agent_id
        self._request_handler = request_handler
        self._start_heartbeat()

    @property
    def client_id(self) -> AgentId[AgentT]:
        """Agent ID of the client."""
        return self._agent_id

    async def close(self) -> None:
        """Close the user client.

        This closes the underlying exchange transport and all handles created
        by this client. The agent's mailbox will not be terminated so the agent
        can be started again later.
        """
        async with self._close_lock:
            if self._closed:
                return
            await self._stop_heartbeat()

            await self._transport.close()
            self._closed = True
            logger.info(
                'Closed exchange client for %s',
                self.client_id,
                extra={'academy.mailbox_id': self.client_id},
            )

    async def _handle_message(self, message: Message[Any]) -> None:
        if message.is_response():
            if message.label is None or message.label not in self._handles:
                logger.warning(
                    'Exchange client for %s received an unexpected response '
                    'message from %s but no corresponding handle exists.',
                    self.client_id,
                    message.src,
                    extra=message.log_extra(),
                )
                return
            handle = self._handles[message.label]
            await handle._process_response(message)
        elif not check_version(message.protocol_version):
            response = message.create_response(
                AcademyErrorResponse(
                    error_code=ErrorCode.INCOMPATIBLE_PROTOCOL,
                    mailbox_id=self.client_id,
                ),
            )
            await self._transport.send(response)
            logger.warning(
                'Exchange client for %s received message with incompatible '
                'version from %s',
                self.client_id,
                message.src,
                extra=message.log_extra(),
            )
        elif message.is_request():
            await self._request_handler(message)
        else:
            raise AssertionError('Unreachable.')


class UserExchangeClient(ExchangeClient[ExchangeTransportT]):
    """User exchange client.

    Warning:
        User exchange clients should only be created via
        [`ExchangeFactory.create_user_client()`][academy.exchange.ExchangeFactory.create_user_client]!

    Args:
        user_id: User ID.
        transport: Exchange transport bound to `user_id`.
        start_listener: Start a message listener thread.
    """

    def __init__(
        self,
        user_id: UserId,
        transport: ExchangeTransportT,
        *,
        start_listener: bool = True,
        config: ExchangeClientConfig | None = None,
    ) -> None:
        super().__init__(
            transport,
            config or ExchangeClientConfig(),
        )
        self._user_id = user_id
        self._listener_task: asyncio.Task[None] | None = None
        if start_listener:
            self._listener_task = spawn_guarded_background_task(
                self._listen_for_messages(),
                name=f'user-exchange-listener-{self.client_id}',
            )
        self._start_heartbeat()

    @property
    def client_id(self) -> UserId:
        """User ID of the client."""
        return self._user_id

    async def close(self) -> None:
        """Close the user client.

        This terminates the user's mailbox, closes the underlying exchange
        transport.
        """
        async with self._close_lock:
            if self._closed:
                return
            # Stop listening for incoming messages.
            await self._stop_listener_task()
            # Stops updating heartbeat
            await self._stop_heartbeat()

            # Delete mailbox
            await self._transport.terminate(self.client_id)
            logger.info(
                f'Terminated mailbox for {self.client_id}',
                extra={'academy.mailbox_id': self.client_id},
            )

            await self._transport.close()
            self._closed = True
            logger.info(
                'Closed exchange client for %s',
                self.client_id,
                extra={'academy.mailbox_id': self.client_id},
            )

    async def _handle_message(self, message: Message[Any]) -> None:
        if message.is_response():
            if message.label is None or message.label not in self._handles:
                logger.warning(
                    'Exchange client for %s received an unexpected response '
                    'message from %s but no corresponding handle exists.',
                    self.client_id,
                    message.src,
                    extra=message.log_extra(),
                )
                return
            handle = self._handles[message.label]
            await handle._process_response(message)
        elif not check_version(message.protocol_version):
            response = message.create_response(
                AcademyErrorResponse(
                    error_code=ErrorCode.INCOMPATIBLE_PROTOCOL,
                    mailbox_id=self.client_id,
                ),
            )
            await self._transport.send(response)
            logger.warning(
                'Exchange client for %s received message with incompatible '
                'version from %s',
                self.client_id,
                message.src,
                extra=message.log_extra(),
            )
        elif message.is_request():
            response = message.create_response(
                AcademyErrorResponse(
                    error_code=ErrorCode.INVALID_CLIENT,
                    mailbox_id=self.client_id,
                ),
            )
            await self._transport.send(response)
            logger.warning(
                'Exchange client for %s received unexpected request message '
                'from %s',
                self.client_id,
                message.src,
                extra=message.log_extra(),
            )
        else:
            raise AssertionError('Unreachable.')

    async def _stop_listener_task(self) -> None:
        if self._listener_task is not None:
            self._listener_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._listener_task
            logger.info(
                f'Stop listening on mailbox {self.client_id}',
                extra={'academy.mailbox_id': self.client_id},
            )
            self._listener_task = None
