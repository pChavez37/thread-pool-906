# Socket Connection Pool

A bounded pool of keep-alive TCP connections keyed by `(host, port)`, with idle eviction
driven by an injectable clock so it can be tested without sleeping.

## Usage

```python
from socket_connection_pool import ConnectionPool

# A socket_factory lets you swap the real TCP connect for a stub in tests or
# demos that must not touch the network. Here we use a tiny in-memory pair so
# the example runs without a live server on 127.0.0.1:8080.
import socket as _socket

class _LoopbackSocket:
    def __init__(self):
        self._buf = bytearray()
        self._closed = False
    def settimeout(self, t):
        pass
    def sendall(self, data):
        if self._closed:
            raise OSError("closed")
        self._buf.extend(data)
    def recv(self, bufsize):
        if self._closed:
            raise OSError("closed")
        if not self._buf:
            return b""
        chunk = bytes(self._buf[:bufsize])
        del self._buf[:bufsize]
        return chunk
    def close(self):
        self._closed = True

def make_socket(host, port):
    return _LoopbackSocket()

pool = ConnectionPool(max_total=16, idle_timeout=60.0, socket_factory=make_socket)

conn = pool.acquire("127.0.0.1", 8080)
try:
    conn.socket.sendall(b"ping\n")
    data = conn.socket.recv(4096)
finally:
    # Return the connection to the pool for reuse, or close it outright.
    conn.close(reuse=True)

# Periodically drop connections that have sat idle too long.
pool.reap_idle()

# Shut down: closes all idle connections. Borrowed ones close when their
# PooledConnection.close() is called.
pool.close()
```

## Why

Re-establishing TCP connections per request is wasteful when the same backend is hit
repeatedly. This pool keeps a bounded set of sockets alive between uses and evicts
ones that have been idle long enough that the peer may have given up on them.

The trade-off: there is no background reaper thread. The caller must invoke
`reap_idle()` (for example, from an existing event-loop tick or a periodic job).
A background thread would own its own lifecycle, shutdown ordering, and testability
problems that this library deliberately avoids. If you want automatic eviction,
schedule `reap_idle()` yourself.

## Edges you will hit

- `close(reuse=False)` is the escape hatch for sockets you know are in a bad state
  (half-closed, peer reset). Returning a broken socket to the pool just hands the
  next caller a dud. The pool cannot detect every broken-socket case cheaply, so
  it trusts the caller to mark reuse=False when something went wrong.
- The pool does not track borrowed connections. `reap_idle()` and `close()` only
  affect idle sockets. A connection currently in use survives both and is closed
  when you call `PooledConnection.close()`.
- `max_total` caps idle connections. When the pool is full and you return a
  socket, that socket is closed immediately rather than queued.

## Exports

- `ConnectionPool(max_total=16, idle_timeout=60.0, connect_timeout=5.0, clock=None, socket_factory=None)`
  - `acquire(host, port) -> PooledConnection`
  - `reap_idle() -> int` (count of connections evicted)
  - `close() -> None`
  - `idle_count -> int`, `idle_count_for(host, port) -> int`
- `PooledConnection`
  - `socket` property: the underlying `socket.socket`
  - `close(reuse=True) -> None`
