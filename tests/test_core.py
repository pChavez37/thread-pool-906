import socket as _socket
import unittest

from socket_connection_pool import ConnectionPool, PooledConnection


class FakeSocket:
    """Stand-in for socket.socket that records lifecycle events without touching the
    network. We track connected pairs by (host, port) so tests can assert reuse.
    """

    _all_created = []  # type: ignore

    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.closed = False
        self.send_calls = []
        self.recv_calls = []
        FakeSocket._all_created.append(self)

    def settimeout(self, t):
        self._timeout = t

    def send(self, data):
        self.send_calls.append(data)
        return len(data)

    def recv(self, bufsize):
        self.recv_calls.append(bufsize)
        return b""

    def close(self):
        self.closed = True

    def fileno(self):
        # Some stdlib paths call fileno; raise to make it clear this is a fake.
        raise OSError("FakeSocket has no real fileno")


def make_factory():
    """Return a fresh factory with a fresh creation log. Tests want isolation."""
    FakeSocket._all_created = []

    def factory(host, port):
        return FakeSocket(host, port)

    return factory


class FakeClock:
    """Monotonic-ish clock that only advances when we say so."""

    def __init__(self, start=0.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestConnectionPool(unittest.TestCase):
    def _make_pool(self, **kw):
        kw.setdefault("socket_factory", make_factory())
        kw.setdefault("clock", FakeClock())
        return ConnectionPool(**kw)

    def test_acquire_creates_new_when_empty(self):
        pool = self._make_pool()
        conn = pool.acquire("127.0.0.1", 8080)
        self.assertIsInstance(conn, PooledConnection)
        self.assertIsInstance(conn.socket, FakeSocket)
        self.assertEqual(conn.socket.host, "127.0.0.1")
        self.assertEqual(conn.socket.port, 8080)
        pool.close()

    def test_release_then_acquire_reuses_socket(self):
        pool = self._make_pool()
        c1 = pool.acquire("127.0.0.1", 8080)
        sock1 = c1.socket
        c1.close(reuse=True)
        c2 = pool.acquire("127.0.0.1", 8080)
        self.assertIs(c2.socket, sock1)
        c2.close(reuse=False)
        pool.close()

    def test_release_with_reuse_false_closes(self):
        pool = self._make_pool()
        conn = pool.acquire("127.0.0.1", 8080)
        sock = conn.socket
        conn.close(reuse=False)
        self.assertTrue(sock.closed)
        self.assertEqual(pool.idle_count, 0)
        pool.close()

    def test_keys_are_independent(self):
        pool = self._make_pool()
        a = pool.acquire("127.0.0.1", 8080)
        b = pool.acquire("127.0.0.1", 8081)
        a.close(reuse=True)
        b.close(reuse=True)
        self.assertEqual(pool.idle_count_for("127.0.0.1", 8080), 1)
        self.assertEqual(pool.idle_count_for("127.0.0.1", 8081), 1)
        pool.close()

    def test_max_total_enforced_on_return(self):
        pool = self._make_pool(max_total=2)
        conns = [pool.acquire("127.0.0.1", 8080) for _ in range(3)]
        socks = [c.socket for c in conns]
        for c in conns:
            c.close(reuse=True)
        # Only 2 of the 3 returned sockets should be retained.
        self.assertEqual(pool.idle_count, 2)
        # Exactly one of the three sockets should have been closed.
        closed = [s for s in socks if s.closed]
        self.assertEqual(len(closed), 1)
        pool.close()

    def test_reap_idle_removes_expired(self):
        clock = FakeClock()
        pool = self._make_pool(clock=clock, idle_timeout=10.0)
        c = pool.acquire("127.0.0.1", 8080)
        sock = c.socket
        c.close(reuse=True)
        self.assertEqual(pool.idle_count, 1)
        clock.advance(11.0)
        reaped = pool.reap_idle()
        self.assertEqual(reaped, 1)
        self.assertEqual(pool.idle_count, 0)
        self.assertTrue(sock.closed)
        pool.close()

    def test_reap_idle_keeps_fresh(self):
        clock = FakeClock()
        pool = self._make_pool(clock=clock, idle_timeout=10.0)
        c = pool.acquire("127.0.0.1", 8080)
        sock = c.socket
        c.close(reuse=True)
        clock.advance(5.0)
        reaped = pool.reap_idle()
        self.assertEqual(reaped, 0)
        self.assertEqual(pool.idle_count, 1)
        self.assertFalse(sock.closed)
        pool.close()

    def test_close_closes_all_idle_and_blocks_acquire(self):
        pool = self._make_pool()
        c1 = pool.acquire("127.0.0.1", 8080)
        c2 = pool.acquire("127.0.0.1", 8081)
        s1, s2 = c1.socket, c2.socket
        c1.close(reuse=True)
        c2.close(reuse=True)
        pool.close()
        self.assertTrue(s1.closed)
        self.assertTrue(s2.closed)
        self.assertEqual(pool.idle_count, 0)
        with self.assertRaises(RuntimeError):
            pool.acquire("127.0.0.1", 8080)

    def test_close_then_reclaim_closes_socket(self):
        pool = self._make_pool()
        conn = pool.acquire("127.0.0.1", 8080)
        sock = conn.socket
        pool.close()
        # Returning a connection after close should close it, not queue it.
        conn.close(reuse=True)
        self.assertTrue(sock.closed)
        self.assertEqual(pool.idle_count, 0)

    def test_double_close_is_noop(self):
        pool = self._make_pool()
        conn = pool.acquire("127.0.0.1", 8080)
        conn.close(reuse=True)
        # Second close must not raise and must not double-add to the pool.
        conn.close(reuse=True)
        self.assertEqual(pool.idle_count, 1)
        pool.close()

    def test_invalid_args(self):
        pool = self._make_pool()
        with self.assertRaises(ValueError):
            pool.acquire("", 8080)
        with self.assertRaises(ValueError):
            pool.acquire("127.0.0.1", 0)
        with self.assertRaises(ValueError):
            pool.acquire("127.0.0.1", 70000)
        with self.assertRaises(ValueError):
            pool.acquire("127.0.0.1", "8080")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            ConnectionPool(max_total=0)
        with self.assertRaises(ValueError):
            ConnectionPool(idle_timeout=-1)
        pool.close()

    def test_expired_skipped_during_acquire(self):
        clock = FakeClock()
        pool = self._make_pool(clock=clock, idle_timeout=10.0)
        c1 = pool.acquire("127.0.0.1", 8080)
        old_sock = c1.socket
        c1.close(reuse=True)
        clock.advance(11.0)
        # Acquire should skip the expired entry and create a fresh socket.
        c2 = pool.acquire("127.0.0.1", 8080)
        self.assertIsNot(c2.socket, old_sock)
        self.assertTrue(old_sock.closed)
        c2.close(reuse=False)
        pool.close()


if __name__ == "__main__":
    unittest.main()
