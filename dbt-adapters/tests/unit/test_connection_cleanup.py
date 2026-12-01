import threading
from typing import Callable, List, Optional

import pytest

from dbt.adapters.base import connections as base_connections
from dbt.adapters.contracts.connection import Connection, ConnectionState

from tests.unit.fixtures.credentials import CredentialsStub


class HandleStub:
    """A connection handle that records whether it was closed"""

    def __init__(self, on_close: Optional[Callable[[], None]] = None) -> None:
        self.closed = False
        self.on_close = on_close

    def close(self) -> None:
        if self.on_close is not None:
            self.on_close()
        self.closed = True


def add_connections(
    adapter, handles: List[HandleStub], state: ConnectionState = ConnectionState.OPEN
) -> List[Connection]:
    connections = []
    for index, handle in enumerate(handles):
        connection = Connection(
            type="test",
            name=f"connection_{index}",
            credentials=CredentialsStub("test_database", "test_schema"),
            state=state,
            handle=handle,
        )
        # the key is normally the id of the thread that owns the connection
        adapter.connections.thread_connections[index] = connection
        connections.append(connection)
    return connections


class TestCleanupAll:
    def test_closes_open_connections_concurrently(self, adapter):
        count = 8
        # every close waits for all the others, so this only passes if they overlap
        barrier = threading.Barrier(count, timeout=10)
        handles = [HandleStub(on_close=barrier.wait) for _ in range(count)]
        connections = add_connections(adapter, handles)

        adapter.connections.cleanup_all()

        assert all(handle.closed for handle in handles)
        assert all(connection.state == ConnectionState.CLOSED for connection in connections)
        assert adapter.connections.thread_connections == {}

    def test_closes_a_single_connection(self, adapter):
        handles = [HandleStub()]
        connections = add_connections(adapter, handles)

        adapter.connections.cleanup_all()

        assert handles[0].closed
        assert connections[0].state == ConnectionState.CLOSED
        assert adapter.connections.thread_connections == {}

    def test_does_not_close_connections_that_are_not_open(self, adapter):
        handles = [HandleStub(), HandleStub()]
        add_connections(adapter, handles, state=ConnectionState.CLOSED)

        adapter.connections.cleanup_all()

        assert not any(handle.closed for handle in handles)
        assert adapter.connections.thread_connections == {}

    def test_limits_the_number_of_concurrent_closes(self, adapter, monkeypatch):
        monkeypatch.setattr(base_connections, "CLEANUP_MAX_WORKERS", 2)
        lock = threading.Lock()
        active = 0
        most_active = 0
        overlapped = threading.Event()

        def on_close() -> None:
            nonlocal active, most_active
            with lock:
                active += 1
                most_active = max(most_active, active)
                if active > 1:
                    overlapped.set()
            # give another close the chance to start before this one finishes
            overlapped.wait(timeout=1)
            with lock:
                active -= 1

        handles = [HandleStub(on_close=on_close) for _ in range(6)]
        add_connections(adapter, handles)

        adapter.connections.cleanup_all()

        assert all(handle.closed for handle in handles)
        assert most_active == 2

    def test_closes_the_remaining_connections_when_one_fails(self, adapter):
        def fail() -> None:
            raise RuntimeError("failed to close")

        failing = HandleStub(on_close=fail)
        handles = [HandleStub(), failing, HandleStub(), HandleStub()]
        add_connections(adapter, handles)

        with pytest.raises(RuntimeError, match="failed to close"):
            adapter.connections.cleanup_all()

        assert all(handle.closed for handle in handles if handle is not failing)
        assert adapter.connections.thread_connections == {}
