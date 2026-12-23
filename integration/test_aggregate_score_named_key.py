import struct

import pytest
from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchTestCaseBase
from valkeytestframework.conftest import resource_port_tracker

# A score named `__key` is rejected, as FT.HYBRID rejects YIELD_SCORE_AS
# __key. Before, the server aborted.

VEC = struct.pack("<2f", 1, 2)
ERROR = "Score name `__key` attempts to redefine the reserved `__key` field"


class TestAggregateScoreNamedKey(ValkeySearchTestCaseBase):

    def test_score_named_key_is_rejected(self):
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "d:", "SCHEMA",
            "vec", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2",
        ) == b"OK"
        client.hset("d:1", mapping={"vec": VEC})
        for query in (
            "*=>[KNN 1 @vec $q AS __key]",
            "@vec:[VECTOR_RANGE 5 $q]=>{$YIELD_DISTANCE_AS: __key}",
        ):
            with pytest.raises(ResponseError, match=ERROR):
                client.execute_command(
                    "FT.AGGREGATE", "idx", query,
                    "PARAMS", "2", "q", VEC, "DIALECT", "2",
                )
        assert client.ping()
