from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Tuple


@dataclass
class _Entry:
    """A single idle connection waiting for reuse."""

    sock: socket.socket
    last_used: float


class PooledConnection:
    """A borrowed connection. It is returned to the pool on close().

    Borrowed connections are removed from the pool's idle list at acquisition
    time, so we don't need to track them in a separate structure. Returning
    puts them back (if there's room and they aren't closed) and dropping simply
    closes the socket. We rely on the caller to always call close() rather than
    holding a raw socket.
    """

    def __init__(
        self,
        pool: "ConnectionPool",
        sock: socket.socket,
        key: Tuple[str, int],
    ) -> None:
        self._pool = pool
        self._sock = sock
        self._key = key
        self._closed = False

    @property
    def socket(self) -> socket.socket:
        """The underlying socket. Accessing it is allowed so callers can send/recv."""
        return self._sock

    def close(self, reuse: bool = True) -> None:
        """Return the connection to the pool if reuse is True and the pool has room;
        otherwise close the underlying socket. Safe to call multiple times; subsequent
calls are no-ops.
        """
        if self._closed:
            return
        self._closed = True
        self._pool._reclaim(self._key, self._sock, reuse)


class ConnectionPool:
    """Bounded pool of keep-alive TCP connections keyed by (host, port).

    The pool holds at most max_total idle connections. When the limit is reached,
    returning a connection closes it rather than queueing it.

    Idle eviction: connections whose last_used timestamp is older than idle_timeout
    seconds are closed and dropped by reap_idle(). We do not evict automatically
    in the background; the caller is expected to invoke reap_idle() periodically.
    Keeping the reaper explicit avoids a background thread and its lifecycle
    complications, which matters for short-lived processes and tests.

    The clock is injectable so tests don't depend on wall time.
    """

    def __init__(
        self,
        *,
        max_total: int = 16,
        idle_timeout: float = 60.0,
        connect_timeout: Optional[float] = 5.0,
        clock: Optional[Callable[[], float]] = None,
        socket_factory: Optional[Callable[[str, int], socket.socket]] = None,
    ) -> None:
        if max_total < 1:
            raise ValueError("max_total must be >= 1")
        if idle_timeout < 0:
            raise ValueError("idle_timeout must be >= 0")
        if connect_timeout is not None and connect_timeout < 0:
            raise ValueError("connect_timeout must be >= 0 or None")

        self._max_total = max_total
        self._idle_timeout = idle_timeout
        self._connect_timeout = connect_timeout
        self._clock = clock if clock is not None else time.monotonic
        # Factory lets tests substitute a fake that doesn't touch the network.
        self._socket_factory = socket_factory if socket_factory is not None else _default_connect
        self._idle: Dict[Tuple[str, int], List[_Entry]] = {}
        self._lock = threading.Lock()
        self._closed = False

    def acquire(self, host: str, port: int) -> PooledConnection:
        """Get a connection to (host, port), reusing an idle one if available.

        Raises RuntimeError if the pool has been closed.
        """
        if not host:
            raise ValueError("host must be a non-empty string")
        if not isinstance(port, int) or port <= 0 or port > 65535:
            raise ValueError("port must be an int in [1, 65535]")

        key = (host, port)
        with self._lock:
            if self._closed:
                raise RuntimeError("pool is closed")
            entries = self._idle.get(key)
            while entries:
                entry = entries.pop()
                if self._is_expired(entry):
                    _safe_close(entry.sock)
                    continue
                return PooledConnection(self, entry.sock, key)

        sock = self._socket_factory(host, port)
        if self._connect_timeout is not None:
            sock.settimeout(self._connect_timeout)
        return PooledConnection(self, sock, key)

    def _is_expired(self, entry: _Entry) -> bool:
        return (self._clock() - entry.last_used) > self._idle_timeout

    def _reclaim(self, key: Tuple[str, int], sock: socket.socket, reuse: bool) -> None:
        with self._lock:
            if self._closed or not reuse:
                _safe_close(sock)
                return
            entries = self._idle.setdefault(key, [])
            if sum(len(v) for v in self._idle.values()) >= self._max_total:
                _safe_close(sock)
                return
            entries.append(_Entry(sock, self._clock()))

    def reap_idle(self) -> int:
        """Close and remove all idle connections that have exceeded idle_timeout.
        Returns the number of connections reaped. Does not affect borrowed
        connections (the pool doesn't track them).
        """
        reaped = 0
        with self._lock:
            for key, entries in list(self._idle.items()):
                keep: List[_Entry] = []
                while entries:
                    entry = entries.pop()
                    if self._is_expired(entry):
                        _safe_close(entry.sock)
                        reaped += 1
                    else:
                        keep.append(entry)
                keep.reverse()
                if keep:
                    self._idle[key] = keep
                else:
                    self._idle.pop(key, None)
        return reaped

    def close(self) -> None:
        """Close all idle connections and mark the pool closed. Borrowed connections
        are unaffected; they will be closed when their PooledConnection.close() is
        called.
        """
        with self._lock:
            self._closed = True
            for entries in self._idle.values():
                for entry in entries:
                    _safe_close(entry.sock)
            self._idle.clear()

    @property
    def idle_count(self) -> int:
        """Total idle connections across all keys. Primarily for tests/inspection."""
        with self._lock:
            return sum(len(v) for v in self._idle.values())

    def idle_count_for(self, host: str, port: int) -> int:
        """Idle connections for a specific key. For tests/inspection."""
        with self._lock:
            entries = self._idle.get((host, port))
            return len(entries) if entries else 0


def _default_connect(host: str, port: int) -> socket.socket:
    """Default socket factory: real TCP connect. Kept out of the class so tests can
    substitute a fake without monkeypatching. We use create_connection because it
    handles getaddrinfo and retry across addresses, which is what most callers want.
    """
    return socket.create_connection((host, port))


def _safe_close(sock: socket.socket) -> None:
    """Close a socket without raising. Sockets can be in states where close() raises
    (e.g., already shut down); in pool teardown we don't want one bad socket to abort
    cleanup of the rest.
    """
    try:
        sock.close()
    except OSError:
        pass
