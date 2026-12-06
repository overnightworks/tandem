"""Typed narrow boundary over redis-py commands whose signatures leave `**kwargs` untyped."""

from collections.abc import AsyncIterator, Iterable, Mapping
from types import TracebackType
from typing import Protocol, cast

from redis import Redis as SyncRedis
from redis.asyncio import Redis


class _FromUrl[ClientT](Protocol):
    def from_url(self, url: str, **options: object) -> ClientT: ...


class TypedPubSub(Protocol):
    async def __aenter__(self) -> TypedPubSub: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None: ...

    async def subscribe(self, *args: str) -> None: ...

    async def get_message(self, *, timeout: float | None = 0.0) -> Mapping[str, object] | None: ...


class TypedRedis(Protocol):
    async def ping(self) -> bool: ...

    async def publish(self, channel: str, message: bytes | str) -> int: ...

    def pubsub(self, *, ignore_subscribe_messages: bool = False) -> TypedPubSub: ...

    async def pubsub_numsub(self, *channels: str) -> list[tuple[bytes | str, int]]: ...

    async def pubsub_channels(self, pattern: str = "*") -> list[bytes | str]: ...

    async def client_list(self, _type: str | None = None) -> list[dict[str, str]]: ...

    async def client_kill_filter(
        self, *, _id: str | None = None, _type: str | None = None
    ) -> int: ...

    async def client_getname(self) -> bytes | str | None: ...

    async def acl_setuser(
        self,
        username: str,
        *,
        enabled: bool = False,
        nopass: bool = False,
        passwords: Iterable[str] | None = None,
        commands: Iterable[str] | None = None,
        keys: Iterable[str] | None = None,
        channels: Iterable[str] | None = None,
        reset_channels: bool = False,
    ) -> bool: ...

    async def acl_deluser(self, *username: str) -> int: ...

    async def acl_log(self, count: int | None = None) -> list[dict[str, object]]: ...

    async def time(self) -> tuple[int, int]: ...

    def scan_iter(self, *, match: str | None = None) -> AsyncIterator[str]: ...

    async def zrange(
        self, name: str, start: int, end: int, *, withscores: bool = False
    ) -> list[tuple[bytes | str, float]]: ...

    async def execute_command(self, *args: object, **options: object) -> object: ...


def typed_redis(client: Redis) -> TypedRedis:
    """View `client` through the narrow strictly typed command protocol used by tests."""
    return cast(TypedRedis, client)


def redis_from_url(url: str, **options: object) -> Redis:
    """Construct an async `Redis` client from `url` without exposing redis-py's untyped kwargs."""
    return cast(_FromUrl[Redis], Redis).from_url(url, **options)


def sync_redis_from_url(url: str) -> SyncRedis:
    """Construct a sync `Redis` client from `url` without exposing redis-py's untyped kwargs."""
    return cast(_FromUrl[SyncRedis], SyncRedis).from_url(url)
