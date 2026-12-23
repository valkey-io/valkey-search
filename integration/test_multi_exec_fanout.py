"""A search or FT.INFO sent right after a MULTI/EXEC sees it whole.

A shard that serves a fan-out request applies the index's queued MULTI/EXEC
writes before it searches or reports, as a local query does. A search or
FT.INFO sent to any node right after EXEC therefore counts every key that the
transaction wrote.
"""

import struct

from ft_info_parser import FTInfoParser
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchClusterTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util import waiters
from utils import IndexingTestHelper, find_local_key, pausepoint_hit, run_in_thread

# Reached while a writer re-indexes a key that has text.
PAUSEPOINT = "delete_key_data_stem_update"
VEC = struct.pack("<2f", 1.0, 2.0)


class TestMultiExecFanout(ValkeySearchClusterTestCaseDebugMode):
    def append_startup_args(self, args: dict[str, str]) -> dict[str, str]:
        args = super().append_startup_args(args)
        # More writer threads than the transaction has keys: a queue that holds
        # as many keys as there are writer threads drains without a search.
        args["search.writer-threads"] = "4"
        return args

    def _setup(self):
        """Index hw; keys k1 and k2 live on primary 1, queries go to primary 0."""
        self.coordinator: Valkey = self.client_for_primary(0)
        self.owner: Valkey = self.client_for_primary(1)
        self.tag = find_local_key(self.owner, "tag")
        self.k1, self.k2 = f"w:{{{self.tag}}}1", f"w:{{{self.tag}}}2"
        self.coordinator.execute_command(
            "FT.CREATE", "hw", "ON", "HASH", "PREFIX", "1", "w:", "SCHEMA",
            "t", "TEXT", "n", "NUMERIC",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2",
        )
        self.owner.hset(self.k1, mapping={"t": "running", "u": "1"})
        # k2 has no text, so applying it never stops at PAUSEPOINT.
        self.owner.hset(self.k2, mapping={"n": 0})
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self.get_all_primary_clients(), "hw"
        )

    def _commit(self, fields):
        """MULTI; HSET k1 fields; HSET k2 fields; EXEC on the keys' primary."""
        tx = self.owner.pipeline(transaction=True)
        tx.hset(self.k1, mapping=fields)
        tx.hset(self.k2, mapping=fields)
        tx.execute()

    def test_fanout_search_sees_whole_transaction(self):
        self._setup()
        self._commit({"n": 1})
        reply = self.coordinator.execute_command(
            "FT.SEARCH", "hw", "@n:[1 1]", "NOCONTENT"
        )
        assert reply[0] == 2, reply

    def test_fanout_aggregate_sees_whole_transaction(self):
        self._setup()
        self._commit({"n": 1})
        reply = self.coordinator.execute_command(
            "FT.AGGREGATE", "hw", "@n:[1 1]", "LOAD", "1", "@n"
        )
        assert len(reply) - 1 == 2, reply

    def test_fanout_hybrid_sees_whole_transaction(self):
        self._setup()
        self._commit({"n": 1, "v": VEC})
        reply = self.coordinator.execute_command(
            "FT.HYBRID", "hw", "SEARCH", "@n:[1 1]",
            "VSIM", "@v", "$q", "KNN", "2", "K", "10",
            "PARAMS", "2", "q", VEC,
        )
        assert reply[0] == 2, reply

    def _commit_new_keys(self):
        """MULTI; HSET two new keys; EXEC on the keys' primary."""
        tx = self.owner.pipeline(transaction=True)
        tx.hset(f"w:{{{self.tag}}}3", mapping={"n": 1})
        tx.hset(f"w:{{{self.tag}}}4", mapping={"n": 1})
        tx.execute()

    def test_local_info_sees_whole_transaction(self):
        self._setup()
        before = IndexingTestHelper.get_ft_info(self.owner, "hw").num_records
        self._commit_new_keys()
        # num_docs is counted when the write arrives; num_records only when a
        # writer indexes it.
        after = IndexingTestHelper.get_ft_info(self.owner, "hw").num_records
        assert after == before + 2, (before, after)

    def test_fanout_info_sees_whole_transaction(self):
        self._setup()
        reply = self.coordinator.execute_command("FT.INFO", "hw", "PRIMARY")
        before = FTInfoParser(reply).num_records
        self._commit_new_keys()
        # PRIMARY scope sums num_records over the primaries; CLUSTER scope does
        # not report it.
        reply = self.coordinator.execute_command("FT.INFO", "hw", "PRIMARY")
        after = FTInfoParser(reply).num_records
        assert after == before + 2, (before, after)

    def test_fanout_sees_transaction_over_inflight_write(self):
        """A writer still applies a client's write to k1 when a transaction
        writes k1 and k2, and the search arrives while it does."""
        self._setup()
        self.owner.execute_command("FT._DEBUG", "PAUSEPOINT", "SET", PAUSEPOINT)
        writer = self.new_client_for_primary(1)
        thread, _, error = run_in_thread(lambda: writer.hset(self.k1, "u", "2"))
        waiters.wait_for_true(lambda: pausepoint_hit(self.owner, PAUSEPOINT))
        self._commit({"n": 5})
        rpcs = lambda: int(self.owner.info("SEARCH")["search_search_index_rpc_requests"])
        rpcs_before = rpcs()
        search, reply, search_error = run_in_thread(
            lambda: self.new_client_for_primary(0).execute_command(
                "FT.SEARCH", "hw", "@n:[5 5]", "NOCONTENT"
            )
        )
        # The fan-out reaches the owner while the writer is still paused.
        waiters.wait_for_true(lambda: rpcs() > rpcs_before)
        self.owner.execute_command("FT._DEBUG", "PAUSEPOINT", "RESET", PAUSEPOINT)
        thread.join()
        search.join()
        assert error[0] is None, error[0]
        assert search_error[0] is None, search_error[0]

        assert reply[0][0] == 2 and set(reply[0][1:]) == {
            self.k1.encode(), self.k2.encode()
        }, reply[0]
        # k1: text and numeric records; k2: numeric only.
        assert IndexingTestHelper.get_ft_info(self.owner, "hw").num_records == 3
