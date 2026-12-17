import threading

import pytest
from valkey.exceptions import ConnectionError, ResponseError
from valkey_search_test_case import (
    ValkeySearchTestCaseDebugMode,
    is_sanitizer_enabled,
)
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util import waiters
from utils import IndexingTestHelper, pausepoint_hit

NUM_DOCS = 200


# Both cases exit with memory still allocated: Valkey exits before it frees
# the cancelled search's blocked-client data, and the timeout case skips the
# teardown on purpose. LeakSanitizer reports that as a leak.
@pytest.mark.skipif(
    is_sanitizer_enabled(), reason="the server exits with memory allocated"
)
class TestShutdown(ValkeySearchTestCaseDebugMode):
    """SHUTDOWN while a reader thread is running a search (#1497)."""

    def start_search(self, poll_delay_ms: int) -> threading.Thread:
        """Starts a search whose worker sleeps poll_delay_ms at each cancel
        check, and returns once a reader thread is running it."""
        client = self.server.get_new_client()
        client.execute_command("FT.CREATE", "idx", "SCHEMA", "n", "NUMERIC")
        for i in range(NUM_DOCS):
            client.hset(f"doc:{i}", "n", i)
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
        assert IndexingTestHelper.get_ft_info(client, "idx").num_docs == NUM_DOCS

        # Every poll of the token checks its sources, and each check sleeps.
        for name, value in (
            ("TimeoutPollFrequency", "0"),
            ("ForcePollDelayMs", str(poll_delay_ms)),
        ):
            client.execute_command(
                "FT._DEBUG", "CONTROLLED_VARIABLE", "SET", name, value
            )
        client.execute_command("FT._DEBUG", "PAUSEPOINT", "SET", "Cancel")

        search_client = self.server.get_new_client()

        def search():
            try:
                search_client.execute_command(
                    "FT.SEARCH", "idx", "@n:[0 +inf]", "NOCONTENT",
                    "TIMEOUT", "60000",
                )
            except (ConnectionError, ResponseError):
                pass  # The server exits before it replies.

        thread = threading.Thread(target=search, daemon=True)
        thread.start()
        waiters.wait_for_true(lambda: pausepoint_hit(client, "Cancel"))
        return thread

    def shutdown(self) -> int:
        """Sends SHUTDOWN NOSAVE and returns the server's exit code."""
        try:
            self.server.get_new_client().execute_command("SHUTDOWN", "NOSAVE")
        except ConnectionError:
            pass  # The server closes the connection as it exits.
        self.server.wait_for_shutdown()
        return self.server.server.returncode

    def test_shutdown_cancels_running_search(self):
        # At 100 ms per check, the search over 200 docs would run for about
        # 20 s, past the 5 s join deadline, if SHUTDOWN did not cancel it.
        search = self.start_search(poll_delay_ms=100)
        assert self.shutdown() == 0
        search.join(timeout=60)
        node = self.rg.primary
        assert not node.does_logfile_contains("hung threads:")
        assert node.does_logfile_contains(
            "Deleting all index schemas on SHUTDOWN event"
        )

    def test_shutdown_exits_when_worker_outlives_join_deadline(self):
        # A single 60 s sleep cannot see the cancel, so the reader pool misses
        # the join deadline. The server logs it and exits without teardown.
        search = self.start_search(poll_delay_ms=60000)
        assert self.shutdown() == 0
        search.join(timeout=60)
        node = self.rg.primary
        assert node.does_logfile_contains("hung threads: read-worker-")
        assert node.does_logfile_contains("Skipping index teardown on shutdown")
