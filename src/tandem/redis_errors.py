"""Map redis-py failures onto `StoreError` and its outage classification."""

from redis import exceptions as redis_exceptions
from redis.exceptions import RedisError

from tandem.errors import StoreError


def is_outage(error: RedisError) -> bool:
    """True for a lost connection or a timeout; false for a refusal, rejected credentials included.

    redis-py derives its authentication errors from `ConnectionError`, so they are excluded first.
    """
    if isinstance(
        error, redis_exceptions.AuthenticationError | redis_exceptions.AuthorizationError
    ):
        return False
    return isinstance(error, redis_exceptions.ConnectionError | redis_exceptions.TimeoutError)


def store_error(operation: str, error: RedisError) -> StoreError:
    """The `StoreError` for `operation` failing with `error`; raise it `from error`."""
    return StoreError(f"{operation} failed: {error}", outage=is_outage(error))
