"""Integration tests for full-text query blocking on in-flight mutations."""

import struct

import pytest
import time
from valkey.client import Valkey
from valkey.exceptions import ResponseError
from valkey.cluster import ValkeyCluster
from valkey_search_test_case import (
    ValkeySearchTestCaseDebugMode,
    ValkeySearchClusterTestCaseDebugMode
)
from valkeytestframework.util import waiters
from valkeytestframework.conftest import resource_port_tracker
from utils import IndexingTestHelper, run_in_thread


class TestFullTextInFlightBlockingCMD(ValkeySearchTestCaseDebugMode):
    """Tests for CMD (standalone) mode."""

    def append_startup_args(self, args: dict[str, str]) -> dict[str, str]:
        args = super().append_startup_args(args)
        # Need 2 writer threads for concurrent pausepoint blocking.
        args["search.writer-threads"] = "2"
        return args

    def test_queued_mutation_external_memory_accounting(self):
        """Queued mutations are charged to and released from Valkey memory."""
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        IndexingTestHelper.wait_for_backfill_complete_on_node(client, "idx")

        # Valkey exposes external-memory accounting in INFO DEBUG.
        baseline = client.info("debug").get("used_memory_module_external")
        if baseline is None:
            pytest.skip("Server does not expose external memory accounting")
        payload = "x" * 1000
        expected_charge = len(payload) * 550 // 100
        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        hset_thread = None
        try:
            hset_thread, _, hset_err = run_in_thread(
                lambda: self.server.get_new_client().execute_command(
                    "HSET", "doc:1", "content", payload
                )
            )

            def mutation_is_queued():
                if hset_err[0] is not None:
                    raise hset_err[0]
                if not hset_thread.is_alive():
                    raise RuntimeError("HSET finished before reaching mutation_processing")
                return client.execute_command(
                    "FT._DEBUG PAUSEPOINT TEST", "mutation_processing"
                ) > 0

            waiters.wait_for_true(mutation_is_queued)
            assert client.info("debug")["used_memory_module_external"] == (
                baseline + expected_charge
            )
        finally:
            client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
            if hset_thread is not None:
                hset_thread.join(timeout=waiters.TEST_MAX_WAIT_TIME_SECONDS)
                assert not hset_thread.is_alive(), "HSET is still blocked after reset"

        assert hset_err[0] is None
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
        waiters.wait_for_true(
            lambda: client.info("debug")["used_memory_module_external"] == baseline
        )

    def test_fulltext_inflight_blocking_with_pausepoint(self):
        """Test that full-text queries block and retry on sequential in-flight mutations."""
        client: Valkey = self.server.get_new_client()
 
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        client.execute_command("HSET", "doc:1", "content", "hello world")
        client.execute_command("HSET", "doc:2", "content", "hello there")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
        assert client.execute_command("FT.SEARCH", "idx", "@content:hello")[0] == 2
 
        # Pause mutation processing to keep key in-flight
        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")
 
        # HSET blocks at pausepoint, run in background
        hset1_thread, _, hset1_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "updated1"
            )
        )
        
        def check_hset1():
            if hset1_err[0] is not None:
                raise hset1_err[0]
            if not hset1_thread.is_alive():
                raise RuntimeError("hset1 thread finished unexpectedly")
            return client.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
            
        waiters.wait_for_true(check_hset1)

        # Search blocks on doc:1
        search_thread, search_res, search_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "FT.SEARCH", "idx", "@content:hello"
            )
        )
        def check_search():
            if search_err[0] is not None:
                raise search_err[0]
            if not search_thread.is_alive():
                raise RuntimeError("search thread finished unexpectedly")
            return client.info("SEARCH")["search_text_query_blocked_count"] >= 1

        waiters.wait_for_true(check_search)
        assert search_res[0] is None and search_thread.is_alive()

        # Using another block point for doc:2 at an earlier point than mutation_processing 
        client.execute_command("FT._DEBUG PAUSEPOINT SET block_mutation_queue")

        # HSET doc:2 blocks at block_mutation_queue (not yet tracked)
        hset2_thread, _, hset2_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:2", "content", "updated2 hello"
            )
        )

        def check_hset2():
            if hset2_err[0] is not None:
                raise hset2_err[0]
            if not hset2_thread.is_alive():
                raise RuntimeError("hset2 thread finished unexpectedly")
            return client.execute_command("FT._DEBUG PAUSEPOINT TEST block_mutation_queue") > 0

        waiters.wait_for_true(check_hset2)

        # Release doc:1 to be indexed
        client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset1_thread.join()
        assert hset1_err[0] is None

        # Wait for search to retry and block on doc:2
        waiters.wait_for_true(
            lambda: client.info("SEARCH")["search_text_query_retry_count"] >= 2
        )
        assert search_res[0] is None and search_thread.is_alive()

        # Release doc:2 to be processed
        client.execute_command("FT._DEBUG PAUSEPOINT RESET block_mutation_queue")
        hset2_thread.join()
        search_thread.join()

        assert hset2_err[0] is None
        assert search_err[0] is None
        # After mutation completes, doc:1 is filtered out since it no longer
        # has 'hello' and doc:2 is returned with the new value
        assert search_res[0] == [1, b"doc:2", [b"content", b"updated2 hello"]]

    def test_hybrid_query_with_text_predicate(self):
        """Test that hybrid queries (vector + text) DO block on in-flight mutations."""
        client: Valkey = self.server.get_new_client()

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT", "vec", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2"
        )
        vec1 = struct.pack('<4f', 0.0, 0.0, 0.0, 0.0)
        vec2 = struct.pack('<4f', 1.0, 1.0, 1.0, 1.0)
        client.execute_command("HSET", "doc:1", "content", "hello world", "vec", vec1)
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        hset_thread, _, _ = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "updated", "vec", vec2
            )
        )

        waiters.wait_for_true(
            lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
        )

        # Hybrid query with text component SHOULD block
        search_thread, search_res, search_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "FT.SEARCH", "idx",
                "(@content:hello)=>[KNN 10 @vec $BLOB]",
                "PARAMS", "2", "BLOB", vec1,
                "DIALECT", "2"
            )
        )
        waiters.wait_for_true(
            lambda: client.info("SEARCH")["search_text_query_blocked_count"] >= 1
        )
        assert search_res[0] is None and search_thread.is_alive()

        client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset_thread.join()
        search_thread.join()

        assert search_err[0] is None
        # After mutation completes, "hello" is no longer in the document
        result = search_res[0]
        assert result[0] == 0

    def test_sync_query_with_inflight_mutation(self):
        """FT.SEARCH inside MULTI/EXEC and EVAL replies on the main thread, so
        it blocks until in-flight result keys are indexed, bounded by its
        TIMEOUT (issue #1602)."""
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        client.execute_command("HSET", "doc:1", "content", "hello world")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")
        hset_thread, _, hset_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "bye"
            )
        )
        waiters.wait_for_true(
            lambda: client.execute_command(
                "FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
        )

        def multi_search(query, timeout_ms=1000):
            pipe = client.pipeline(transaction=True)
            pipe.execute_command("FT.SEARCH", "idx", query, "TIMEOUT", timeout_ms)
            return pipe.execute(raise_on_error=False)[0]

        def multi_aggregate(query, timeout_ms=1000):
            # Without LOAD nothing is revalidated and the wait is skipped.
            pipe = client.pipeline(transaction=True)
            pipe.execute_command("FT.AGGREGATE", "idx", query, "LOAD", "1",
                                 "content", "TIMEOUT", timeout_ms)
            return pipe.execute(raise_on_error=False)[0]

        def lua_search(query, timeout_ms=1000):
            return client.eval(
                "return redis.call('FT.SEARCH', 'idx', ARGV[1], 'TIMEOUT', ARGV[2])",
                0, query, timeout_ms,
            )

        blocked = lambda: client.info("SEARCH")["search_text_query_blocked_count"]
        # Term and prefix: the prefix walk reads the per-key tree the paused
        # writer is about to free.
        # The blocked count is what proves the wait was reached: a search
        # that times out before it would raise the same error without it.
        for query in ("@content:hello", "@content:hel*"):
            before = blocked()
            multi_res = multi_search(query)
            assert isinstance(multi_res, ResponseError), multi_res
            assert "timeout" in str(multi_res).lower()
            with pytest.raises(ResponseError, match="(?i)timeout"):
                lua_search(query)
            agg_res = multi_aggregate(query)
            assert isinstance(agg_res, ResponseError), agg_res
            assert "timeout" in str(agg_res).lower()
            assert blocked() == before + 3

        # Release the writer inside the transaction. The search that follows
        # either finds the mutation applied or sees the stale index and waits
        # for it; it must reply fresh either way.
        pipe = client.pipeline(transaction=True)
        pipe.execute_command("FT._DEBUG", "PAUSEPOINT", "RESET", "mutation_processing")
        pipe.execute_command("FT.SEARCH", "idx", "@content:hello", "TIMEOUT", 10000)
        assert pipe.execute()[1] == [0]
        hset_thread.join()
        assert hset_err[0] is None
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        before = blocked()
        assert multi_search("@content:hello", timeout_ms=10000) == [0]
        assert lua_search("@content:bye", timeout_ms=10000) == [
            1, b"doc:1", [b"content", b"bye"]]
        assert blocked() == before

    def test_non_text_nocontent_query_does_not_block(self):
        """Test that NOCONTENT non-text queries on index with text field do NOT block."""
        client: Valkey = self.server.get_new_client()

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT", "category", "TAG"
        )
        client.execute_command("HSET", "doc:1", "content", "hello world", "category", "news")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        hset_thread, _, _ = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "updated", "category", "sports"
            )
        )

        waiters.wait_for_true(
            lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
        )

        # A TAG-only query on an index with a TEXT field blocks, since its rescore
        # reads the text index. NOCONTENT skips the rescore, so it does not block.
        result = client.execute_command("FT.SEARCH", "idx", "@category:{news}", "NOCONTENT")
        assert result is not None
        assert client.info("SEARCH")["search_text_query_blocked_count"] == 0

        client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset_thread.join()

    def test_revalidation_complex_text_queries_match_steady_state(self):
        """Revalidation must return the same results and scores as a normal
        search for positional (INORDER, SLOP, OR + INORDER), expansion (prefix,
        suffix, fuzzy) and stem queries. Each shape runs alone, where the
        background answers from the text iterator, and under an AND with a
        tag, where the background evaluates the predicate per candidate."""
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT", "WITHSUFFIXTRIE", "kind", "TAG"
        )
        original = "hello world running fast"
        client.execute_command("HSET", "doc:1", "content", original, "kind", "a")
        client.execute_command("HSET", "doc:2", "content", "world hello runner", "kind", "a")
        client.execute_command("HSET", "doc:3", "content", "hello big wide world runs", "kind", "a")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        # doc:1 keeps matching the OR, the expansions and the stem, and stops
        # matching the ordered and adjacent phrases.
        mutated = "world then hello runs"
        text_queries = [
            ["@content:(hello|world)", "INORDER"],
            ["@content:(hello world)", "INORDER"],
            ["@content:(hello world)", "SLOP", "0"],
            ["@content:(hello world)", "SLOP", "2"],
            ["@content:(hel*|wor*)", "INORDER"],
            ["@content:(*llo|*rld)"],
            ["@content:(%helo%|%wrld%)"],
            ["@content:running"],
        ]
        queries = text_queries + [
            ["@kind:{a} " + q[0], *q[1:]] for q in text_queries
        ]
        # NOCONTENT (and RETURN 0) skip revalidation, so fetch one field.
        reply_args = ["WITHSCORES", "RETURN", "1", "content"]

        def by_key(reply):
            # [count, key, score, fields, key, score, fields, ...]
            return {reply[i]: float(reply[i + 1]) for i in range(1, len(reply), 3)}

        for query in queries:
            client.execute_command("HSET", "doc:1", "content", original)
            IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
            assert b"doc:1" in by_key(client.execute_command("FT.SEARCH", "idx", *query, *reply_args))

            before = int(client.info("SEARCH")["search_predicate_revalidation"])
            client.execute_command("FT._DEBUG PAUSEPOINT SET background_search_completing")
            search_thread, search_res, search_err = run_in_thread(
                lambda: self.server.get_new_client().execute_command(
                    "FT.SEARCH", "idx", *query, *reply_args
                )
            )
            waiters.wait_for_true(
                lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST background_search_completing") > 0
            )
            client.execute_command("HSET", "doc:1", "content", mutated)
            IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
            client.execute_command("FT._DEBUG PAUSEPOINT RESET background_search_completing")
            search_thread.join()
            assert search_err[0] is None, query
            assert int(client.info("SEARCH")["search_predicate_revalidation"]) > before, query

            revalidated = by_key(search_res[0])
            steady = by_key(client.execute_command("FT.SEARCH", "idx", *query, *reply_args))
            assert revalidated.keys() == steady.keys(), query
            # Only the mutated document is rescored; the others keep the score
            # computed over the corpus as it was.
            if b"doc:1" in steady:
                assert revalidated[b"doc:1"] == pytest.approx(steady[b"doc:1"], abs=1e-4), query

    def test_dropindex_with_blocked_queries(self):
        """
        Regression test against crash bug when an index is dropped while there are queries
        blocked on in-flight mutations. The query clients were previously unblocked without
        setting the private data.
        """
        client: Valkey = self.server.get_new_client()

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        client.execute_command("HSET", "doc:1", "content", "hello world")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        # Plug the mutation queue
        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        hset_thread, _, _ = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "updated"
            )
        )
        waiters.wait_for_true(
            lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
        )

        # Expect the search to be blocked on a conflict with the in flight mutation
        search_thread, search_res, search_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "FT.SEARCH", "idx", "@content:hello"
            )
        )
        waiters.wait_for_true(
            lambda: client.info("SEARCH")["search_text_query_blocked_count"] == 1
        )

        # Drop the index - we no longer expect a crash
        client.execute_command("FT.DROPINDEX", "idx")

        # Complete the mutation and search
        client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset_thread.join()
        search_thread.join()
        # Give the background writer thread some time to complete and release the IndexSchema reference
        time.sleep(0.2)

        # Expect search to error
        assert search_err[0] is not None
        assert b"Index with name 'idx' not found in database 0" in str(search_err[0]).encode()

    def test_dropindex_with_background_queries(self):
        """
        Regression test similar to test_dropindex_with_blocked_queries except the queries are
        still executing on a background worker when the index is dropped. The mutation queue
        is cleared on FT.DROPINDEX and new mutations stop being accepted, so
        PerformKeyContentionCheck() becomes a no-op. Instead we now explicitly error out.
        """
        client: Valkey = self.server.get_new_client()

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        client.execute_command("HSET", "doc:1", "content", "hello world")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")

        # Plug the mutation queue
        client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        hset_thread, _, _ = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "HSET", "doc:1", "content", "updated"
            )
        )
        waiters.wait_for_true(
            lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
        )

        # Pause queries before they exit the background execution
        client.execute_command("FT._DEBUG PAUSEPOINT SET background_search_completing")

        # Expect the search to be blocked on the pauspoint
        search_thread, search_res, search_err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(
                "FT.SEARCH", "idx", "@content:hello", "timeout", "5000"
            )
        )
        waiters.wait_for_true(
            lambda: client.execute_command("FT._DEBUG PAUSEPOINT TEST background_search_completing") > 0
        )

        # Drop the index
        client.execute_command("FT.DROPINDEX", "idx")

        # Complete the search
        client.execute_command("FT._DEBUG PAUSEPOINT RESET background_search_completing")
        client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset_thread.join()
        search_thread.join()

        # Expect search to error rather than returning a result
        assert search_err[0] is not None
        assert b"Index with name 'idx' not found in database 0" in str(search_err[0]).encode()


class TestFullTextInFlightBlockingCME(ValkeySearchClusterTestCaseDebugMode):
    """Tests for CME (cluster) mode."""

    def _find_key_for_node(self, node_client, prefix="doc:test:"):
        """Find a key that belongs to the given node using CLUSTER SLOTS."""
        node_port = node_client.connection_pool.connection_kwargs['port']
        slots_info = node_client.execute_command("CLUSTER", "SLOTS")
        for slot_range in slots_info:
            # slot_range: [start_slot, end_slot, [ip, port, node_id], ...]
            if slot_range[2][1] == node_port:
                for i in range(10000):
                    key = f"{prefix}{i}"
                    if slot_range[0] <= node_client.execute_command("CLUSTER", "KEYSLOT", key) <= slot_range[1]:
                        return key
        return None

    def _find_shard_keys(self, primary_clients):
        """Find one key per shard."""
        return [self._find_key_for_node(nc, f"doc:shard{i}:") for i, nc in enumerate(primary_clients)]

    def test_fulltext_inflight_blocking_cluster_with_pausepoint(self):
        """Test that full-text queries block in cluster mode."""
        client: Valkey = self.client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        primary_clients = self.get_all_primary_clients()
        num_shards = len(primary_clients)

        shard_keys = self._find_shard_keys(primary_clients)
        assert len(shard_keys) == num_shards

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        for i, key in enumerate(shard_keys):
            cluster_client.execute_command("HSET", key, "content", f"hello world {i}")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(primary_clients, "idx")
        assert client.execute_command("FT.SEARCH", "idx", "@content:hello")[0] == num_shards

        # Pause mutation processing on all nodes to simulate inflight keys
        for nc in primary_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        # Update all documents
        hset_threads = []
        for key in shard_keys:
            t, _, _ = run_in_thread(
                lambda k=key: cluster_client.execute_command("HSET", k, "content", "updated")
            )
            hset_threads.append(t)

        waiters.wait_for_true(
            lambda: all(nc.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
                       for nc in primary_clients),
        )

        search_thread, search_res, search_err = run_in_thread(
            lambda: client.execute_command("FT.SEARCH", "idx", "@content:hello")
        )
        waiters.wait_for_true(
            lambda: all(nc.info("SEARCH")["search_text_query_blocked_count"] >= 1
                       for nc in primary_clients)
        )
        # Verify search is still blocked (hasn't returned yet)
        assert search_res[0] is None and search_thread.is_alive()

        # Release pausepoints and wait
        for nc in primary_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        for t in hset_threads:
            t.join()
        search_thread.join()

        assert search_err[0] is None
        # After mutations complete, "hello" is no longer in any document
        result = search_res[0]
        assert result[0] == 0

    def test_blocking_only_on_remote_nodes(self):
        """Test when coordinator is not blocked but remote nodes are blocked."""
        coordinator: Valkey = self.client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        primary_clients = self.get_all_primary_clients()
        remote_clients = primary_clients[1:]

        # Find keys: one for coordinator, one for each remote node
        coordinator_key = self._find_key_for_node(coordinator, "doc:coord:")
        remote_keys = [self._find_key_for_node(nc, f"doc:remote{i}:") for i, nc in enumerate(remote_clients)]

        coordinator.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        cluster_client.execute_command("HSET", coordinator_key, "content", "hello coordinator")
        for key in remote_keys:
            cluster_client.execute_command("HSET", key, "content", "hello remote")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(primary_clients, "idx")

        # Pause only on remote nodes (not coordinator)
        for nc in remote_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        # Update only remote keys
        hset_threads = []
        for key in remote_keys:
            t, _, _ = run_in_thread(
                lambda k=key: cluster_client.execute_command("HSET", k, "content", "updated")
            )
            hset_threads.append(t)

        waiters.wait_for_true(
            lambda: all(nc.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
                       for nc in remote_clients),
        )

        search_thread, search_res, search_err = run_in_thread(
            lambda: coordinator.execute_command("FT.SEARCH", "idx", "@content:hello")
        )
        waiters.wait_for_true(
            lambda: all(nc.info("SEARCH")["search_text_query_blocked_count"] >= 1
                       for nc in remote_clients)
        )
        assert search_res[0] is None and search_thread.is_alive()
        # Coordinator should not be blocked
        assert coordinator.info("SEARCH")["search_text_query_blocked_count"] == 0

        for nc in remote_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        for t in hset_threads:
            t.join()
        search_thread.join()

        assert search_err[0] is None
        # Coordinator doc still has "hello", remote docs updated to "updated"
        result = search_res[0]
        assert result[0] == 1
        assert result[1] == coordinator_key.encode()
        assert result[2] == [b"content", b"hello coordinator"]

    def test_blocking_only_on_coordinator(self):
        """Test when coordinator is blocked but remote nodes are not blocked."""
        coordinator: Valkey = self.client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        primary_clients = self.get_all_primary_clients()
        remote_clients = primary_clients[1:]

        # Find keys: one for coordinator, one for each remote node
        coordinator_key = self._find_key_for_node(coordinator, "doc:coord:")
        remote_keys = [self._find_key_for_node(nc, f"doc:remote{i}:") for i, nc in enumerate(remote_clients)]

        coordinator.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        cluster_client.execute_command("HSET", coordinator_key, "content", "hello coordinator")
        for key in remote_keys:
            cluster_client.execute_command("HSET", key, "content", "hello remote")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(primary_clients, "idx")

        # Pause only on coordinator
        coordinator.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        # Update only coordinator's key
        hset_thread, _, _ = run_in_thread(
            lambda: cluster_client.execute_command("HSET", coordinator_key, "content", "updated")
        )

        waiters.wait_for_true(
            lambda: coordinator.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0,
        )

        search_thread, search_res, search_err = run_in_thread(
            lambda: coordinator.execute_command("FT.SEARCH", "idx", "@content:hello")
        )
        waiters.wait_for_true(
            lambda: coordinator.info("SEARCH")["search_text_query_blocked_count"] >= 1
        )
        assert search_res[0] is None and search_thread.is_alive()
        # Remote nodes should not be blocked
        for nc in remote_clients:
            assert nc.info("SEARCH")["search_text_query_blocked_count"] == 0

        coordinator.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        hset_thread.join()
        search_thread.join()

        assert search_err[0] is None
        # Coordinator doc updated to "updated", remote docs still have "hello"
        result = search_res[0]
        assert result[0] == len(remote_keys)
        assert set(result[1::2]) == {k.encode() for k in remote_keys}
        for fields in result[2::2]:
            assert fields == [b"content", b"hello remote"]

    def test_fulltext_data_correctness_cluster_with_inflight_mutation(self):
        """Test that full-text query results are correct in cluster mode when mutations
        are in-flight, without asserting on the blocking mechanism itself."""
        client: Valkey = self.client_for_primary(0)
        cluster_client: ValkeyCluster = self.new_cluster_client()
        primary_clients = self.get_all_primary_clients()
        num_shards = len(primary_clients)

        shard_keys = self._find_shard_keys(primary_clients)
        assert len(shard_keys) == num_shards

        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT"
        )
        for i, key in enumerate(shard_keys):
            cluster_client.execute_command("HSET", key, "content", f"hello world {i}")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(primary_clients, "idx")
        assert client.execute_command("FT.SEARCH", "idx", "@content:hello")[0] == num_shards

        # Pause mutation processing on all nodes
        for nc in primary_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")

        # Update all documents to remove "hello"
        hset_threads = []
        for key in shard_keys:
            t, _, _ = run_in_thread(
                lambda k=key: cluster_client.execute_command("HSET", k, "content", "updated")
            )
            hset_threads.append(t)

        waiters.wait_for_true(
            lambda: all(nc.execute_command("FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0
                       for nc in primary_clients),
        )

        # Search while mutations are in-flight — only verify data correctness
        search_thread, search_res, search_err = run_in_thread(
            lambda: client.execute_command("FT.SEARCH", "idx", "@content:hello")
        )

        # Wait for search to be dispatched and blocked before releasing,
        # to avoid a race where pausepoints are released mid-dispatch.
        waiters.wait_for_true(
            lambda: all(nc.info("SEARCH")["search_text_query_blocked_count"] >= 1
                       for nc in primary_clients)
        )

        # Release all pausepoints and let everything complete
        for nc in primary_clients:
            nc.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        for t in hset_threads:
            t.join()
        search_thread.join()

        assert search_err[0] is None
        # After mutations complete, no document contains "hello"
        result = search_res[0]
        assert result[0] == 0


class TestFullTextInFlightBlockingCMEBoundedContent(TestFullTextInFlightBlockingCME):
    """Every CME test above again with bounded content fan-out on. A shard
    resolves content for the results the coordinator keeps first and for any
    whose document changed since the search, so writes in flight are checked
    and reflected as in the single-round reply."""

    def append_startup_args(self, args: dict[str, str]) -> dict[str, str]:
        args = super().append_startup_args(args)
        args["search.fanout-bounded-content"] = "yes"
        args["search.fanout-content-min-bytes"] = "0"
        args["search.info-developer-visible"] = "yes"
        return args

    # After the framework's own setup (port tracker, server list) and the
    # cluster's, which pytest would otherwise order freely.
    @pytest.fixture(autouse=True)
    def bound_from_the_first_query(self, setup, setup_test):
        # Otherwise a shape is bounded only after 8 samples, and these tests
        # run one or two queries per shape.
        for client in self.get_all_primary_clients():
            assert client.execute_command(
                "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
                "BoundedContentWarmupSamples", "0") == b"OK"

    def _hot_index(self, count=12, stronger=0):
        """`count` equal documents on one shard, and `stronger` documents that
        outscore them on another; returns (keys, owner, coordinator), keys
        being the hot shard's and the coordinator another primary. Equal
        scores rank by key, so the hot shard's ranking is `keys` in order."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        primary_clients = self.get_all_primary_clients()
        keys = [f"doc:{{hot}}:{i:02d}" for i in range(count)]
        owner_of = lambda key: next(
            i for i, c in enumerate(primary_clients)
            if c.execute_command("CLUSTER", "KEYSLOT", key) in self._owned_slots(c))
        owner_index = owner_of(keys[0])
        coordinator = self.client_for_primary(
            (owner_index + 1) % len(primary_clients))
        coordinator.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "content", "TEXT")
        for key in keys:
            cluster_client.execute_command("HSET", key, "content", "hello world")
        if stronger:
            tag = next(f"cold{i}" for i in range(100)
                       if owner_of(f"doc:{{cold{i}}}:x") != owner_index)
            for i in range(stronger):
                cluster_client.execute_command(
                    "HSET", f"doc:{{{tag}}}:{i:02d}", "content", "hello hello")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            primary_clients, "idx")
        return keys, primary_clients[owner_index], coordinator

    def _search_during_write(self, owner, coordinator, key, content):
        """Runs FT.SEARCH while a write of `key` is held in flight on `owner`;
        returns the reply once the write lands. The query is the first of its
        shape, so nothing learned keeps it from being bounded."""
        cluster_client: ValkeyCluster = self.new_cluster_client()
        owner.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")
        writer, _, _ = run_in_thread(
            lambda: cluster_client.execute_command("HSET", key, "content", content))
        waiters.wait_for_true(lambda: owner.execute_command(
            "FT._DEBUG PAUSEPOINT TEST mutation_processing") > 0)
        blocked = owner.info("SEARCH")["search_text_query_blocked_count"]
        search_thread, search_res, search_err = run_in_thread(
            lambda: coordinator.execute_command("FT.SEARCH", "idx", "@content:hello"))
        # The shard checks the changed result, so it waits for the write.
        waiters.wait_for_true(
            lambda: owner.info("SEARCH")["search_text_query_blocked_count"] > blocked)
        assert search_thread.is_alive()
        owner.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")
        writer.join()
        search_thread.join()
        assert search_err[0] is None
        return search_res[0]

    @staticmethod
    def _counter(client, name):
        return int(client.info("SEARCH")[f"search_{name}"])

    def test_inflight_write_past_the_content_limit(self):
        """A write in flight to a winner past its shard's content limit (6 of
        10 here) blocks round 1 as it blocks the single round, and the reply
        reflects it: the rewritten document no longer matches. (With every
        winner on one shard the window outgrows its content limit, so the
        query also restarts; the write is reflected either way.)"""
        keys, owner, coordinator = self._hot_index()
        target = keys[7]
        bounded = self._counter(coordinator, "bounded_content_queries")

        result = self._search_during_write(owner, coordinator, target, "updated")
        assert target.encode() not in result[1::2]
        assert result[0] == len(keys) - 1
        assert self._counter(coordinator, "bounded_content_queries") > bounded

    def test_inflight_write_into_the_window(self):
        """A write in flight that raises a result its shard returns but that
        ranks below the window into it: the shard refreshes its score, so the
        reply includes it, as the single round does, rather than ranking it on
        its old score. The window is the 5 stronger documents and the hot
        shard's first 5, so its doc 07 is past both its content limit (6) and
        the window."""
        keys, owner, coordinator = self._hot_index(stronger=5)
        target = keys[7]
        bounded = self._counter(coordinator, "bounded_content_queries")

        # "hello" alone outscores "hello world", so it joins the window.
        result = self._search_during_write(owner, coordinator, target, "hello")
        assert self._counter(coordinator, "bounded_content_queries") > bounded
        assert target.encode() in result[1::2]
        # And the same reply as the single round gives.
        for client in self.get_all_primary_clients():
            client.execute_command(
                "CONFIG", "SET", "search.fanout-bounded-content", "no")
        assert coordinator.execute_command(
            "FT.SEARCH", "idx", "@content:hello") == result

    @staticmethod
    def _owned_slots(client):
        port = client.connection_pool.connection_kwargs["port"]
        owned = set()
        for start, end, primary, *_ in client.execute_command("CLUSTER", "SLOTS"):
            if primary[1] == port:
                owned.update(range(start, end + 1))
        return owned
