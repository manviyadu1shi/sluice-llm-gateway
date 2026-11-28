"""Create the Redis client used by gateways (and later workers).

A *blocking* connection pool matters here. redis-py's default pool raises
"Too many connections" once its 100 connections are busy, and the limiter would
treat that like Redis being down and fail open, silently switching quotas off
exactly when traffic peaks. A blocking pool instead makes the 101st caller wait
briefly for a free connection.
"""

from redis.asyncio import BlockingConnectionPool, Redis

MAX_CONNECTIONS = 100
POOL_WAIT_S = 2.0  # how long a caller waits for a free connection
SOCKET_TIMEOUT_S = 0.5  # short, so a hung Redis triggers the limiter's fail mode fast


def make_redis(url: str) -> Redis:
    pool = BlockingConnectionPool.from_url(
        url,
        max_connections=MAX_CONNECTIONS,
        timeout=POOL_WAIT_S,
        socket_timeout=SOCKET_TIMEOUT_S,
        socket_connect_timeout=SOCKET_TIMEOUT_S,
    )
    return Redis(connection_pool=pool)
