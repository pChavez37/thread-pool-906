"""Socket Connection Pool.

A bounded pool of keep-alive TCP connections keyed by (host, port), with
idle eviction driven by an injectable clock so it can be tested without
sleeping.
"""

from socket_connection_pool.core import ConnectionPool, PooledConnection

__all__ = ["ConnectionPool", "PooledConnection"]
