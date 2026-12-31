"""Every shard reads a filter as the coordinator does."""

import struct

import pytest
from valkey import ResponseError
from valkey_search_test_case import ValkeySearchClusterTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker  # noqa: F401

from utils import IndexingTestHelper


class TestShardFilterInput(ValkeySearchClusterTestCaseDebugMode):

    def test_apostrophe_phrase_on_all_shards(self):
        """FT.HYBRID always reads '...' as a phrase; FT.SEARCH by each shard's setting."""
        coordinator = self.client_for_primary(0)
        coordinator.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA", "c", "TEXT", "vec", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2",
        )
        vector = struct.pack("<2f", 0.0, 0.0)
        cluster = self.new_cluster_client()
        keys = {f"doc:{number}".encode() for number in range(10)}
        for key in keys:
            cluster.hset(key, mapping={"c": "wall great", "vec": vector})
        primaries = self.get_all_primary_clients()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(primaries, "idx")
        for client in primaries:
            assert client.dbsize() > 0
            client.config_set("search.emulate-release", "1.0.0")

        def hybrid_keys(expression):
            reply = coordinator.execute_command(
                "FT.HYBRID", "idx", "SEARCH", expression,
                "VSIM", "@vec", "$q", "KNN", "2", "K", "10",
                "FILTER", "1", expression, "LOAD", "1", "@__key",
                "LIMIT", "0", "10", "PARAMS", "2", "q", vector)
            return {dict(zip(row[::2], row[1::2]))[b"__key"] for row in reply[1:]}

        assert hybrid_keys("@c:'wall great'") == keys
        assert hybrid_keys("@c:'great wall'") == set()

        for client in primaries:
            client.config_set("search.emulate-release", "1.3.0")
        coordinator.config_set("search.emulate-release", "1.0.0")
        reply = coordinator.execute_command(
            "FT.SEARCH", "idx", "@c:'great wall'", "NOCONTENT", "ALLSHARDS")
        assert set(reply[1:]) == set(coordinator.keys("doc:*"))

    def test_consistent_search_fails_when_a_shard_has_an_older_index(self):
        """CONSISTENT reports the older index, though the filter does not parse on it."""
        coordinator = self.client_for_primary(0)

        def create(field):
            return ("FT.CREATE", "idx", "ON", "HASH", "SCHEMA", field, "TEXT")

        coordinator.execute_command(*create("other"))
        stale = self.client_for_primary(1)
        pause = ("FT._DEBUG", "CONTROLLED_VARIABLE", "SET", "PauseHandleClusterMessage")
        stale.execute_command(*pause, "yes")
        try:
            coordinator.config_set("search.ft-info-timeout-ms", "100")
            # Both change the index, then time out waiting for the paused shard.
            for command in (("FT.DROPINDEX", "idx"), create("title")):
                with pytest.raises(ResponseError, match="Unable to contact all"):
                    coordinator.execute_command(*command)

            with pytest.raises(ResponseError, match="consistency"):
                coordinator.execute_command(
                    "FT.SEARCH", "idx", "@title:hello", "SOMESHARDS", "CONSISTENT")
        finally:
            stale.execute_command(*pause, "no")
            # A paused message waits in a 100 ms timer; WAIT keeps the server up past it.
            stale.execute_command("WAIT", 1, 200)
