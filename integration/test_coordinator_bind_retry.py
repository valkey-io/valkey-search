import os
import socket
import threading
import time

from valkey_search_test_case import ValkeySearchClusterTestCase, LOGS_DIR
from valkeytestframework.conftest import resource_port_tracker

COORDINATOR_PORT_OFFSET = 20294


class TestCoordinatorBindRetry(ValkeySearchClusterTestCase):
    """Issue #1776: the module must load when the coordinator port is busy at
    first and becomes free during the bind retry loop."""

    CLUSTER_SIZE = 1

    def start_server(self, port, test_name, **kwargs):
        logfile = f"{LOGS_DIR}/{test_name}/logfile-primary-{port}.log"
        holder = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        holder.bind(("::", port + COORDINATOR_PORT_OFFSET))
        holder.listen()

        def release_after_first_failure():
            # Release only once the module has failed its first bind, so the
            # retry path is always the one exercised.
            deadline = time.time() + 30
            while time.time() < deadline:
                try:
                    with open(logfile) as f:
                        if "Failed to start Coordinator Server on port" in f.read():
                            break
                except FileNotFoundError:
                    pass
                time.sleep(0.02)
            holder.close()

        t = threading.Thread(target=release_after_first_failure, daemon=True)
        t.start()
        try:
            return super().start_server(port, test_name, **kwargs)
        finally:
            t.join()

    def test_module_loads_after_bind_retry(self):
        node = self.replication_groups[0].primary
        assert node.does_logfile_contains(
            "Failed to start Coordinator Server on port"
        )
        assert node.does_logfile_contains(
            "Successfully started Coordinator Server"
        )
        assert not node.does_logfile_contains(
            "Failed to start Coordinator Server on [::]"
        )
        modules = node.client.execute_command("MODULE", "LIST")
        assert any(b"search" in str(m).encode() for m in modules)
        with socket.create_connection(
            ("::1", node.server.port + COORDINATOR_PORT_OFFSET), timeout=5
        ):
            pass
