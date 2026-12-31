"""Every shard reads a filter as the coordinator does."""

import struct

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
