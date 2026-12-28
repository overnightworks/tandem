"""Script: run a caller's Lua next to `LUA_KIT`, with Redis failures reported as StoreError."""

import secrets

from redis import exceptions as redis_errors

from tandem.client import Client
from tandem.lua import LUA_KIT
from tandem.redis_errors import store_error

_TOKEN_BYTES = 16  # 128 random bits per token


def fresh_token() -> str:
    """A random token of 128 bits, as hex."""
    return secrets.token_hex(_TOKEN_BYTES)


class Script:
    def __init__(self, redis: Client, source: str) -> None:
        """Prepare `source`, which runs after `LUA_KIT`, on the host's client."""
        self._script = redis.register_script(LUA_KIT + source)

    async def run(self, keys: list[str], args: list[str | int | bytes]) -> object:
        """Run the script by its SHA (loading it on NOSCRIPT) and return Redis's raw reply.

        The host client's own `Retry` governs a lost connection and can run the script again after a
        lost reply; tandem adds no retry. Every Redis failure raises `StoreError`.
        """
        try:
            return await self._script(keys=keys, args=args)
        except redis_errors.RedisError as error:
            raise store_error("running a script", error) from error


class ScriptFamily:
    """The scripts of one family on one client: the same KEYS, a constant start of ARGV, and the
    reply's string decoding by the client's own encoder."""

    def __init__(self, redis: Client, keys: list[str], *leading: int) -> None:
        self._redis = redis
        self._keys = keys
        self._leading = leading
        self._scripts: dict[str, Script] = {}

    async def run(self, source: str, *arguments: str | int | bytes) -> object:
        """Run `source` with KEYS the family's keys and ARGV the family's `leading` then
        `arguments`; the source is prepared at its first run."""
        if source not in self._scripts:
            self._scripts[source] = Script(self._redis, source)
        return await self._scripts[source].run(self._keys, [*self._leading, *arguments])

    def text(self, value: object) -> str:
        return self._redis.get_encoder().decode(value, force=True)

    def readable_text(self, value: object) -> str | None:
        """`text` of a value another process may have written: None when the reply holds none, or
        bytes that are no text in the client's encoding."""
        try:
            return self.text(value)
        except UnicodeDecodeError:
            return None
