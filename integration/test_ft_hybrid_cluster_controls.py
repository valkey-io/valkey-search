"""FT.HYBRID under injected cluster failures.

FT.HYBRID fans out both arms to every shard and fuses what comes back, so the
ways a fanout can fail are the ways it can silently answer from less than the
whole cluster. These drive each failure the module can inject and assert which
of them is an error and which is a short answer, because getting that backwards
is how a wrong result reads as a correct one.

Modelled on test_ft_search_partition_consistency_controls.py, which does the
same for FT.SEARCH.
"""

import struct

from valkey import ResponseError
from valkey.client import Valkey
from valkeytestframework.conftest import resource_port_tracker
from valkey_search_test_case import ValkeySearchClusterTestCaseDebugMode
from indexes import ClusterTestUtils
import pytest


def _vec(*xs: float) -> bytes:
    return struct.pack(f"<{len(xs)}f", *xs)


class TestFtHybridClusterControls(ClusterTestUtils,
                                  ValkeySearchClusterTestCaseDebugMode):
    INDEX = "hyb"
    Q = _vec(0.0, 0.0, 0.0, 0.0)
    DOCS = 60

    def _setup(self):
        self.execute_primaries(["flushall sync"])
        self.config_set("search.info-developer-visible", "yes")
        client: Valkey = self.new_cluster_client()
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "HASH", "PREFIX", "1", "d:",
            "SCHEMA", "title", "TEXT",
            "vec", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2")
        for i in range(1, self.DOCS + 1):
            client.hset(f"d:{i:03d}", mapping={
                "title": "hello world",
                "vec": _vec(float(i), 0.0, 0.0, 0.0)})
        return client

    def _hybrid(self, client: Valkey, *extra):
        return client.execute_command(
            "FT.HYBRID", self.INDEX,
            "SEARCH", "@title:hello",
            "VSIM", "@vec", "$q", "KNN", "2", "K", "40",
            "COMBINE", "RRF", "4", "WINDOW", "100", "YIELD_SCORE_AS", "h",
            "LIMIT", "0", "100",
            *extra,
            "PARAMS", "2", "q", self.Q,
            target_nodes=self.new_cluster_client().get_default_node())

    def _count(self, client: Valkey, *extra) -> int:
        reply = self._hybrid(client, *extra)
        return reply[0] if isinstance(reply, list) else 0

    def test_slot_fingerprint_mismatch(self):
        """A cluster-map change under the query. With the consistency check
        refused the reply stands; with it demanded the command has to fail
        rather than answer from a map it no longer trusts."""
        client = self._setup()
        nominal = self._count(client)
        assert nominal > 0

        self.control_set("ForceInvalidSlotFingerprint", "yes")
        try:
            self.config_set("search.enable-consistent-results", "no")
            assert self._count(client) == nominal

            self.config_set("search.enable-consistent-results", "yes")
            # A consistency failure fails the command as a consistency
            # failure whether or not partial results are allowed:
            # partial-results tolerance covers a shard that dropped out, not a
            # cluster map the reply can no longer be trusted to have been
            # assembled from. The message is asserted because with partial
            # results allowed the query used to fail only indirectly, through
            # the cancellation the failing shard fires, and so reported itself
            # as a timeout.
            for partial in ("no", "yes"):
                self.config_set("search.enable-partial-results", partial)
                with pytest.raises(ResponseError,
                                   match="consistency check failed"):
                    self._hybrid(client)
        finally:
            self.control_set("ForceInvalidSlotFingerprint", "no")
            self.config_set("search.enable-consistent-results", "no")
            self.config_set("search.enable-partial-results", "yes")

    def test_fanout_timeout_is_an_error_either_way(self):
        """A forced timeout must surface as an error, never as an empty-but-fine
        reply -- a timeout that reads as "no matches" is the worst shape this
        failure can take.

        It errors whether or not partial results are allowed, and that is the
        right answer rather than a gap in the setting: the injection cancels
        every token including the coordinator's own, so there is no surviving
        shard for a partial reply to be assembled from. Per-shard tolerance is
        covered by test_index_fingerprint_mismatch_on_one_shard, where the
        other shards stay healthy."""
        client = self._setup()
        assert self._count(client) > 0

        self.control_set("ForceTimeout", "yes")
        self.control_set("TimeoutPollFrequency", "0")
        try:
            for partial in ("no", "yes"):
                self.config_set("search.enable-partial-results", partial)
                with pytest.raises(ResponseError, match=r"(?i)timeout|cancel"):
                    self._hybrid(client)
        finally:
            self.control_set("ForceTimeout", "no")
            self.control_set("TimeoutPollFrequency", "50")
            self.config_set("search.enable-partial-results", "yes")

    def test_shard_side_rejection(self):
        """A shard refusing the work for queue depth is a failure of that
        shard's arm, so it follows the partial-results setting like any
        other."""
        client = self._setup()
        nominal = self._count(client)
        assert nominal > 0

        self.control_set("ForceServerQueueDepthExceeded", "yes")
        try:
            self.config_set("search.enable-partial-results", "no")
            with pytest.raises(ResponseError):
                self._hybrid(client)
        finally:
            self.control_set("ForceServerQueueDepthExceeded", "no")
            self.config_set("search.enable-partial-results", "yes")

    def test_index_fingerprint_mismatch_on_one_shard(self):
        """One coordinator sends a stale index fingerprint to each remote
        shard. Partial results may include only its own local matches."""
        self._setup()
        nominal = self._hybrid_via(0)
        assert nominal[0] > 0

        one = self.client_for_primary(0)
        one.execute_command("ft._debug", "CONTROLLED_VARIABLE", "set",
                            "ForceInvalidIndexFingerprint", "yes")
        try:
            self.config_set("search.enable-partial-results", "no")
            with pytest.raises(ResponseError):
                self._hybrid_via(0)

            self.config_set("search.enable-partial-results", "yes")
            # No early cancellation in this mode. Each remote shard rejects
            # one two-arm RPC and one retry, independent of the arm count.
            failures = (
                "search_coordinator_client_search_index_partition_failure_count")
            before = one.info("SEARCH")[failures]
            tolerated = self._hybrid_via(0)
            attempts = one.info("SEARCH")[failures] - before
            assert attempts == 2 * (self.CLUSTER_SIZE - 1)
            assert 0 < tolerated[0] < nominal[0]
            assert self._keys(tolerated) == set(one.keys("d:*"))
        finally:
            one.execute_command("ft._debug", "CONTROLLED_VARIABLE", "set",
                                "ForceInvalidIndexFingerprint", "no")
            self.config_set("search.enable-partial-results", "yes")

    def _hybrid_via(self, primary: int):
        """Runs FT.HYBRID with the given primary as coordinator."""
        return self.client_for_primary(primary).execute_command(
            "FT.HYBRID", self.INDEX,
            "SEARCH", "@title:hello",
            "VSIM", "@vec", "$q", "KNN", "2", "K", "40",
            "COMBINE", "RRF", "4", "WINDOW", "100", "YIELD_SCORE_AS", "h",
            "LIMIT", "0", "100",
            "PARAMS", "2", "q", self.Q)

    @staticmethod
    def _keys(reply) -> set:
        return {dict(zip(rec[::2], rec[1::2]))[b"__key"] for rec in reply[1:]}

    def _force_arm_failure(self, primary: int, arm: int):
        self.client_for_primary(primary).execute_command(
            "ft._debug", "CONTROLLED_VARIABLE", "set",
            "ForceMultiArmFailure", str(arm))

    def _assert_one_arm_failure_drops_shard(self, coordinator: int,
                                            failing: int):
        """A failing arm drops its shard: an error, or no keys from it."""
        self._setup()
        nominal = self._keys(self._hybrid_via(coordinator))
        assert len(nominal) == self.DOCS
        owned = set(self.client_for_primary(failing).keys("d:*"))
        assert owned, "the failing shard must own some of the keys"
        try:
            for arm in (0, 1):
                self._force_arm_failure(failing, arm)
                self.config_set("search.enable-partial-results", "no")
                with pytest.raises(ResponseError):
                    self._hybrid_via(coordinator)

                self.config_set("search.enable-partial-results", "yes")
                assert self._keys(self._hybrid_via(coordinator)) == (
                    nominal - owned), f"arm {arm} failed on shard {failing}"
        finally:
            self._force_arm_failure(failing, -1)
            self.config_set("search.enable-partial-results", "yes")

    def test_one_arm_failing_on_a_remote_shard(self):
        """The failing shard is a remote one."""
        self._assert_one_arm_failure_drops_shard(coordinator=1, failing=0)

    def test_one_arm_failing_on_the_coordinator_shard(self):
        """The failing shard is the coordinator's own (#1420)."""
        self._assert_one_arm_failure_drops_shard(coordinator=0, failing=0)
