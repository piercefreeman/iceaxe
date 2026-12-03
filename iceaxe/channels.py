import asyncio
from collections.abc import AsyncIterator
from dataclasses import InitVar, dataclass, field
from typing import Any, Generic, TypeVar

import asyncpg
from pydantic import TypeAdapter

T = TypeVar("T")


@dataclass(frozen=True)
class Channel(Generic[T]):
    """
    A named PostgreSQL notification channel with a Pydantic payload schema.

    Define channels once and share them between publishers and subscribers.
    ``payload_type`` accepts any annotation supported by Pydantic, including
    ``Annotated`` discriminated unions and named type aliases. Supply the type
    parameter explicitly to preserve typing for both notification methods:

    ```python
    user_events = Channel[UserEvent]("user_events", UserEvent)
    ```

    Channel names must contain 1–63 UTF-8 bytes and cannot contain null bytes.
    """

    name: str
    payload_type: InitVar[Any]
    _adapter: TypeAdapter[T] = field(init=False, repr=False, compare=False)

    def __post_init__(self, payload_type: Any) -> None:
        if not self.name or "\0" in self.name or len(self.name.encode("utf-8")) > 63:
            raise ValueError(
                "Channel names must contain 1–63 UTF-8 bytes without nulls"
            )
        object.__setattr__(self, "_adapter", TypeAdapter(payload_type))


class _Subscription(AsyncIterator[T]):
    def __init__(self, channel: Channel[T], max_queue_size: int) -> None:
        self._channel = channel
        self._queue: asyncio.Queue[str | None] = asyncio.Queue(max_queue_size)
        self._error: Exception | None = None
        self._reading = False

    def __aiter__(self) -> "_Subscription[T]":
        return self

    async def __anext__(self) -> T:
        if self._reading:
            raise RuntimeError(
                "A notification subscription supports one reader at a time"
            )
        if self._error is not None:
            raise self._error
        self._reading = True
        try:
            payload = await self._queue.get()
            if self._error is not None:
                raise self._error
            assert payload is not None
            return self._channel._adapter.validate_json(payload)
        finally:
            self._reading = False

    def _fail(self, error: Exception) -> None:
        if self._error is None:
            self._error = error
            # Wake an idle consumer; a nonempty queue already wakes it.
            if self._queue.empty():
                self._queue.put_nowait(None)

    def _on_notification(
        self, connection: asyncpg.Connection, pid: int, channel: str, payload: str
    ) -> None:
        if self._error is not None:
            return
        try:
            self._queue.put_nowait(payload)
        except asyncio.QueueFull:
            self._fail(
                BufferError(f"Notification queue overflow on {self._channel.name!r}")
            )

    def _on_termination(self, connection: asyncpg.Connection) -> None:
        self._fail(
            ConnectionError(
                f"Notification connection closed for {self._channel.name!r}"
            )
        )
