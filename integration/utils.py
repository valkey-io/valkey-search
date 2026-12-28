"""
Utility functions and helper classes for Valkey Search integration tests.
"""

import functools
import os
import platform
import shutil
import threading

import pytest
from typing import Dict, Any, Optional
from valkey.client import Valkey
from valkey import ResponseError
from ft_info_parser import FTInfoParser
from valkeytestframework.util import waiters


def server_threads(pid: int) -> int:
    """Threads of the server process, without jemalloc's background threads.

    jemalloc starts one when an allocation first touches a new arena, which
    can be a module's first write from a worker thread, so they would make a
    "no new threads" check depend on allocation timing.
    """
    count = 0
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{tid}/comm") as comm:
                if comm.read().strip() != "jemalloc_bg_thd":
                    count += 1
        except FileNotFoundError:
            pass  # The thread exited while we listed them.
    return count


def wait_for_background_tasks(timeout=30):
    """Decorator that, after the test body runs, waits until the server reports
    zero in-flight asynchronous query operations before returning.

    This ensures the system is idle before the fixture teardown shuts the server
    down. Otherwise an async query that is still completing (e.g. a search whose
    background worker has not yet finished) would leak its state - including the
    shared_ptr to the index it references - and be reported as a leak at process
    exit under ASAN.

    The count is published by the server as the developer-visible INFO field
    `search_async_queries_in_flight`. A busy wait (polling) is sufficient. In
    cluster mode a query fans out across nodes, so every node is drained."""
    def decorator(func):
        @functools.wraps(func)
        def wrapper(self, *args, **kwargs):
            result = func(self, *args, **kwargs)
            wait_for_async_queries_drained(self, timeout=timeout)
            return result
        return wrapper
    return decorator


def wait_for_async_queries_drained(test_case, timeout=30):
    """Busy-wait until every server node reports zero in-flight asynchronous
    query operations (the developer-visible INFO field
    `search_async_queries_in_flight`), so the system is idle before the fixture
    teardown shuts the servers down. Works for both single-node and cluster
    test cases (a fanned-out query may be in flight on several nodes)."""
    nodes = getattr(test_case, "nodes", None)
    clients = [node.client for node in nodes] if nodes else [test_case.client]
    # The in-flight counter is a developer-visible INFO field.
    for client in clients:
        client.execute_command("CONFIG SET search.info-developer-visible yes")
    for client in clients:
        waiters.wait_for_equal(
            lambda c=client: int(
                c.info("SEARCH")["search_async_queries_in_flight"]
            ),
            0,
            timeout=timeout,
        )

def run_in_thread(func):
    """Run func in thread, return (thread, result, error) for later inspection."""
    result, error = [None], [None]
    def wrapper():
        try:
            result[0] = func()
        except Exception as e:
            error[0] = e
    t = threading.Thread(target=wrapper)
    t.start()
    return t, result, error

def find_local_key(client: Valkey, prefix: str = "key:") -> str:
    """
    Find a key whose slot is owned by the given node client.

    CLUSTER SLOTS sample output
    [
        [0, 5460,
            ["127.0.0.1", 30001, "09dbe9720cda62f7865eabc5fd8857c5d2678366", ["hostname", "host-1.valkey.example.com"]],
            ["127.0.0.1", 30004, "821d8ca00d7ccf931ed3ffc7e3db0599d2271abf", ["hostname", "host-2.valkey.example.com"]]],
        [5461, 10922, ...],
        [10923, 16383, ...],
    ]
    """
    node_port = client.connection_pool.connection_kwargs['port']
    for slot_range in client.execute_command("CLUSTER", "SLOTS"):
        if slot_range[2][1] == node_port:
            for i in range(10000):
                key = f"{prefix}{i}"
                if slot_range[0] <= client.execute_command("CLUSTER", "KEYSLOT", key) <= slot_range[1]:
                    return key
    raise RuntimeError(f"No key found for node on port {node_port}")

def pausepoint_hit(client, pausepoint_name):
    """Predicate: True once at least one thread is paused at the pausepoint.

    PAUSEPOINT TEST returns the number of threads currently paused at the
    pausepoint. Use with the standard waiter, which scales its timeout up
    automatically under ASAN:

        waiters.wait_for_true(lambda: pausepoint_hit(client, pausepoint_name))
    """
    return client.execute_command("FT._DEBUG", "PAUSEPOINT", "TEST", pausepoint_name) > 0

def start_server_with_old_module(test_case, testdir, dbfilename, version,
                                 wait_for_ping=False, connect_client=False):
    """Start a valkey server with an older search module, loading an existing RDB.

    Maps version → integration/module/{version}-libsearch.so.zip.
    Extracts the binary into testdir to avoid polluting the source tree.

    Returns (server, client, logfile, module_path).
    """
    server_path = os.getenv("VALKEY_SERVER_PATH")
    module_path = extract_old_module(testdir, version)

    server, client = test_case.create_server(
        testdir=testdir,
        server_path=server_path,
        args={
            "appendonly": "no",
            "dbfilename": dbfilename,
            "loadmodule": module_path,
        },
        wait_for_ping=wait_for_ping,
        connect_client=connect_client,
    )

    logfile = os.path.join(server.cwd, server.args["logfile"])
    return server, client, logfile, module_path


def extract_old_module(testdir, version):
    """Extract an older search module binary for this machine into testdir.

    Maps version → integration/module/{version}-libsearch.so.zip. Skips the
    test if the zip, or this machine's binary inside it, is missing.

    Returns the extracted module path.
    """
    module_dir = os.path.join(os.path.dirname(__file__), "module")
    zip_path = os.path.join(module_dir, f"{version}-libsearch.so.zip")

    if not os.path.exists(zip_path):
        import pytest
        pytest.skip(f"{version} module binary not found at {zip_path}")

    import zipfile
    module_members = {
        "x86_64": f"{version}-libsearch.so",
        "aarch64": f"{version}-libsearch-aarch64.so",
        "arm64": f"{version}-libsearch-aarch64.so",
    }
    module_member = module_members.get(platform.machine())
    if module_member is None:
        import pytest
        pytest.skip(
            f"{version} module fixture is unavailable for {platform.machine()}"
        )
    module_path = os.path.join(testdir, f"{version}-libsearch.so")
    with zipfile.ZipFile(zip_path, "r") as zf:
        if module_member not in zf.namelist():
            import pytest
            pytest.skip(f"{zip_path} has no {module_member}")
        with zf.open(module_member) as source, open(module_path, "wb") as target:
            shutil.copyfileobj(source, target)
    os.chmod(module_path, 0o755)
    return module_path


def cleanup_module_binary(module_path):
    """Remove an extracted module binary."""
    if module_path and os.path.exists(module_path):
        os.remove(module_path)


# SVS_VAMANA is built on x86_64 and aarch64 Linux only (src/indexes/CMakeLists.txt);
# elsewhere FT.CREATE with it returns an error, so its tests are skipped.
SVS_AVAILABLE = platform.system() == "Linux" and platform.machine() in (
    "x86_64", "amd64", "aarch64", "arm64")
requires_svs = pytest.mark.skipif(
    not SVS_AVAILABLE, reason="SVS_VAMANA is not built on this platform")
# For algorithm parameter lists that include SVS_VAMANA.
SVS_VAMANA_PARAM = pytest.param("SVS_VAMANA", marks=requires_svs)


def skip_if_san_build():
    """Skip the test if running under ASAN/TSAN (old binaries are incompatible)."""
    import pytest
    if os.environ.get("SAN_BUILD", "no") != "no":
        pytest.skip("Old module binary is not ASAN/TSAN-compatible")


class IndexingTestHelper:
    """Helper class containing common functions for testing indexing operations."""
    @staticmethod
    def get_ft_info(client: Valkey, index_name: str, cluster=False) -> FTInfoParser:
        """Execute FT.INFO command and return FTInfoParser instance."""
        if cluster:
            info_response = client.execute_command("FT.INFO", index_name, "CLUSTER")
        else:
            info_response = client.execute_command("FT.INFO", index_name)
        return FTInfoParser(info_response)
    
    @staticmethod
    def get_ft_list(client: Valkey) -> set:
        """Execute FT._LIST command and return normalized set of index names as strings."""
        result = client.execute_command("FT._LIST")
        normalized = set()
        for item in result:
            if isinstance(item, bytes):
                normalized.add(item.decode('utf-8'))
            else:
                normalized.add(str(item))
        return normalized
    
    @staticmethod
    def is_indexing_complete_on_node(client: Valkey, index_name: str) -> bool:
        """
        Check if indexing is complete on a specific node.
        
        This is the most comprehensive check that verifies both backfill completion
        and that the index is in ready state.
        
        """
        parser = IndexingTestHelper.get_ft_info(client, index_name)
        return parser.is_backfill_complete() and parser.is_ready() and parser.mutation_queue_size == 0

    @staticmethod
    def is_backfill_complete_on_node(client: Valkey, index_name: str) -> bool:
        """Check if backfill is complete on a single node."""
        parser = IndexingTestHelper.get_ft_info(client, index_name)
        return parser.is_backfill_complete()

    @staticmethod
    def wait_for_backfill_complete_on_node(client: Valkey, index_name: str) -> bool:
        """Check if backfill is complete on a single node."""
        waiters.wait_for_true(lambda: IndexingTestHelper.is_backfill_complete_on_node(client, index_name))
    
    @staticmethod
    def wait_for_indexing_complete_on_node(client: Valkey, index_name: str):
        """Wait for indexing to complete on a single node."""
        waiters.wait_for_true(lambda: IndexingTestHelper.is_indexing_complete_on_node(client, index_name))
    
    @staticmethod
    def is_indexing_complete_cluster(client: Valkey, index_name: str) -> bool:
        """Check if indexing is complete on a cluster node using CLUSTER mode.""" 
        parser = IndexingTestHelper.get_ft_info(client, index_name, cluster=True)
        return parser.is_backfill_complete() and parser.is_ready() and parser.mutation_queue_size == 0
    
    @staticmethod
    def wait_for_indexing_complete_on_all_nodes(clients: list, index_name: str):
        """Wait for indexing to complete on all provided nodes."""
        
        def check_all_nodes_complete():
            return all(
                IndexingTestHelper.is_indexing_complete_on_node(client, index_name) 
                for client in clients
            )
        
        waiters.wait_for_true(check_all_nodes_complete)


def compatibility_usage(client: Valkey) -> Dict[str, int]:
    """The INFO field search_compatibility_usage as {label: count}.

    The server reports it as a comma-separated list of label=count, which
    valkey-py parses into a dict; an empty list comes back as ""."""
    return client.info("SEARCH").get("search_compatibility_usage") or {}
