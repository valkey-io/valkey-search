"""A KNN reply describes the documents as they are, not as they were.

A document rewritten while a query is running is re-checked against the query's
filter at content-fetch time. These cover the other half of that: its distance
is recomputed against the vector it holds now, and the reply is put back in
order once it has been. The last case covers FT.HYBRID, whose VSIM arm does the
same work in RevalidateArmsBeforeFusion before the arms are fused.

The VECTOR_RANGE cases at the end cover the filter half for a range query: a
rewritten document stays in the reply only if the vector it holds now is in
range.
"""

import struct

import pytest

from valkey.client import Valkey
from valkey.exceptions import ResponseError
from valkey_search_test_case import (
    ValkeySearchClusterTestCaseDebugMode,
    ValkeySearchTestCaseDebugMode,
)
from valkeytestframework.util import waiters
from valkeytestframework.conftest import resource_port_tracker
from utils import IndexingTestHelper, find_local_key, run_in_thread


def _vec(*xs: float) -> bytes:
    return struct.pack(f"<{len(xs)}f", *xs)


# Writes to j:1 at [1, 0, 0, 0], parked while a query reads the old index.
_JSON_WRITES = {
    "vector": ("JSON.SET", "j:1", "$.vec", "[5, 0, 0, 0]"),
    "missing": ("JSON.DEL", "j:1", "$.vec"),
    "wrong_dimension": ("JSON.SET", "j:1", "$.vec", "[1, 0, 0]"),
    "non_numeric": ("JSON.SET", "j:1", "$.vec", '["bad", 0, 0, 0]'),
}

# (key, distance) rows of a KNN 4 query at the origin, per write above.
_UNTOUCHED = [(b"j:2", 4), (b"j:3", 9), (b"j:4", 16)]
_JSON_KNN_EXPECTED = {
    "vector": _UNTOUCHED + [(b"j:1", 25)],
    "missing": _UNTOUCHED,
    "wrong_dimension": _UNTOUCHED,
    "non_numeric": _UNTOUCHED,
}


class TestVectorMutationRescore(ValkeySearchTestCaseDebugMode):
    INDEX = "idx"
    # The origin, so a document's distance is the square of its first
    # coordinate and the ordering is obvious by eye.
    Q = _vec(0.0, 0.0, 0.0, 0.0)

    def append_startup_args(self, args: dict[str, str]) -> dict[str, str]:
        args = super().append_startup_args(args)
        # A second writer thread so the parked mutation does not starve the
        # rest of the pool.
        args["search.writer-threads"] = "2"
        # FT.HYBRID dispatches its arms in parallel and needs room for both;
        # the KNN cases here do not care either way.
        args["search.reader-threads"] = "4"
        return args

    def setup_index(self, client: Valkey) -> None:
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "HASH", "PREFIX", "1", "d:",
            "SCHEMA",
            "price", "NUMERIC",
            "vec", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2")
        for i in range(1, 5):
            client.hset(f"d:{i}", mapping={
                "price": i, "vec": _vec(float(i), 0.0, 0.0, 0.0)})
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, self.INDEX)

    def knn(self, client: Valkey, *extra):
        """(key, distance) per row, in the order the reply carried them."""
        result = client.execute_command(
            "FT.SEARCH", self.INDEX, "@price:[0 100]=>[KNN 4 @vec $q AS dist]",
            "RETURN", "2", "dist", "price", *extra,
            "DIALECT", "2", "PARAMS", "2", "q", self.Q)
        rows = []
        for i in range(1, len(result), 2):
            fields = {result[i + 1][j]: result[i + 1][j + 1]
                      for j in range(0, len(result[i + 1]), 2)}
            rows.append((result[i], fields[b"dist"]))
        return rows

    def _park_mutation(self, client: Valkey, *write):
        """Queue a write and hold it at the mutation pausepoint.

        The write lands in the database immediately; only the index update
        waits. So while this is parked the index still describes the old
        document and the database already holds the new one, which is the
        window a query has to get right.
        """
        client.execute_command(
            "FT._DEBUG", "PAUSEPOINT", "SET", "mutation_processing")
        thread, _, err = run_in_thread(
            lambda: self.server.get_new_client().execute_command(*write))
        waiters.wait_for_true(
            lambda: client.execute_command(
                "FT._DEBUG", "PAUSEPOINT", "TEST", "mutation_processing") >= 1,
            timeout=5)
        return thread, err

    def _release(self, client: Valkey, thread, err):
        client.execute_command(
            "FT._DEBUG", "PAUSEPOINT", "RESET", "mutation_processing")
        thread.join()
        assert err[0] is None
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, self.INDEX)

    def projected_prices(self, client):
        """Only indexed fields are requested, so the index can prefill the row."""
        return client.execute_command(
            "FT.SEARCH", self.INDEX, "*=>[KNN 4 @vec $q]",
            "RETURN", 1, "price", "DIALECT", 2, "PARAMS", 2, "q", self.Q)

    def test_dense_rechecks_prefilled_projection(self):
        """A changed local hit needs both a fresh price and a fresh distance."""
        client = self.server.get_new_client()
        self.setup_index(client)
        assert self.projected_prices(client)[1] == b"d:1"
        thread, err = self._park_mutation(
            client, "HSET", "d:1", "price", "42", "vec", _vec(99.0, 0, 0, 0))
        try:
            rows = self.projected_prices(client)
        finally:
            self._release(client, thread, err)
        assert rows[1::2] == [b"d:2", b"d:3", b"d:4", b"d:1"]
        assert float(rows[-1][1]) == 42

    def test_distance_is_recomputed_and_the_reply_reordered(self):
        """d:1 is nearest, then its vector moves to the far end. The reply has
        to report where it is now, and rank it there."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)
        assert [k for k, _ in self.knn(client)] == [b"d:1", b"d:2", b"d:3",
                                                    b"d:4"]

        thread, err = self._park_mutation(
            client, "HSET", "d:1", "price", "1", "vec", _vec(99.0, 0, 0, 0))
        during = self.knn(client)
        self._release(client, thread, err)
        after = self.knn(client)

        assert during == after, (
            f"reply taken across the mutation differs from a settled one: "
            f"{during} vs {after}")
        # 99 squared, and last.
        assert during[-1][0] == b"d:1"
        assert abs(float(during[-1][1]) - 9801.0) < 1e-3

    def test_distance_is_recomputed_when_the_vector_moves_closer(self):
        """The same in the other direction: a document that moved nearer has
        to rise, not merely report a smaller number."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        thread, err = self._park_mutation(
            client, "HSET", "d:4", "price", "4", "vec", _vec(0.5, 0, 0, 0))
        during = self.knn(client)
        self._release(client, thread, err)
        after = self.knn(client)

        assert during == after
        assert during[0][0] == b"d:4"
        assert abs(float(during[0][1]) - 0.25) < 1e-3

    def test_an_explicit_sortby_sees_the_recomputed_distance(self):
        """SORTBY on the distance alias runs after the reply path has
        refreshed it, so it sorts on the fresh value."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        thread, err = self._park_mutation(
            client, "HSET", "d:1", "price", "1", "vec", _vec(99.0, 0, 0, 0))
        during = self.knn(client, "SORTBY", "dist", "DESC")
        self._release(client, thread, err)
        after = self.knn(client, "SORTBY", "dist", "DESC")

        assert during == after
        # Furthest first, and d:1 is now the furthest.
        assert during[0][0] == b"d:1"

    def test_a_document_that_stopped_matching_is_still_dropped(self):
        """The re-filter half is unchanged: a document whose mutation takes it
        out of the query's filter leaves the reply, rather than being rescored
        into a new position."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        thread, err = self._park_mutation(
            client, "HSET", "d:1", "price", "999", "vec", _vec(1.0, 0, 0, 0))
        during = self.knn(client)
        self._release(client, thread, err)

        assert [k for k, _ in during] == [b"d:2", b"d:3", b"d:4"]

    @pytest.mark.parametrize("write", [
        ("HDEL", "d:1", "vec"),
        ("HSET", "d:1", "vec", _vec(1.0, 0.0, 0.0)),
    ], ids=["missing", "wrong_dimension"])
    @pytest.mark.parametrize("fields", [
        (), ("RETURN", "2", "dist", "price"),
    ], ids=["all", "no_vector"])
    def test_knn_drops_a_document_without_a_valid_current_vector(
            self, write, fields):
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)
        thread, err = self._park_mutation(client, *write)
        try:
            result = client.execute_command(
                "FT.SEARCH", self.INDEX,
                "@price:[0 100]=>[KNN 4 @vec $q AS dist]", *fields,
                "DIALECT", "2", "PARAMS", "2", "q", self.Q)
        finally:
            self._release(client, thread, err)
        assert result[0] == 3, result
        assert result[1::2] == [b"d:2", b"d:3", b"d:4"], result

    @pytest.mark.parametrize("write, expected", [
        (("HSET", "d:1", "vec", struct.pack("<If", 7, 0.5)), 0.5),
        (("HSET", "d:1", "vec", struct.pack("<If", 8, 3.0)), None),
        (("HSET", "d:1", "vec", b"invalid"), None),
        (("HDEL", "d:1", "vec"), None),
    ])
    @pytest.mark.parametrize("large", [False, True])
    def test_sparse_revalidation(self, write, expected, large):
        """Updated sparse scores, overlap and field removal apply before reply."""
        client = self.server.get_new_client()
        if large and write[0] == "HSET":
            tail = b"".join(struct.pack("<If", i, 0) for i in range(10, 10 + 8191))
            write = (*write[:-1], write[-1] + tail)
        self.Q = struct.pack("<If", 7, 1.0)
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "HASH", "PREFIX", "1", "d:",
            "SCHEMA", "price", "NUMERIC", "vec", "SPARSE")
        for key, weight in (("d:1", 2.0), ("d:2", 1.0)):
            client.hset(key, mapping={
                "price": 1, "vec": struct.pack("<If", 7, weight)})
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, self.INDEX)
        assert [k for k, _ in self.knn(client)] == [b"d:1", b"d:2"]

        thread, err = self._park_mutation(client, *write)
        try:
            rows = self.knn(client)
        finally:
            self._release(client, thread, err)
        assert rows == self.knn(client)
        want = [(b"d:2", -1.0)]
        if expected is not None:
            want.append((b"d:1", -expected))
        assert [(k, float(d)) for k, d in rows] == want

    @pytest.mark.parametrize("hybrid", [False, True])
    @pytest.mark.parametrize("partial", ["yes", "no"])
    @pytest.mark.parametrize("large", [False, True])
    def test_sparse_overflow_after_write(self, hybrid, partial, large):
        """A valid but overflowing replacement must fail both reply paths."""
        client = self.server.get_new_client()
        client.config_set("search.enable-partial-results", partial)
        self.Q = struct.pack("<If", 7, 2.0)
        client.execute_command("FT.CREATE", self.INDEX, "ON", "HASH",
                               "SCHEMA", "price", "NUMERIC", "vec", "SPARSE")
        client.hset("d:1", mapping={"price": 1, "vec": struct.pack("<If", 7, 1)})
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, self.INDEX)
        assert self.knn(client)[0][0] == b"d:1"
        value = struct.pack("<If", 7, 3e38)
        if large:
            value += b"".join(struct.pack("<If", i, 0) for i in range(10, 10 + 8191))
        write = ("HSET", "d:1", "vec", value)
        before = client.info("SEARCH")
        with pytest.raises(ResponseError, match="exceeds FLOAT32"):
            if hybrid:
                self._hybrid_during_write(client, *write)
            else:
                thread, err = self._park_mutation(client, *write)
                try:
                    self.knn(client)
                finally:
                    self._release(client, thread, err)

        if not hybrid:
            after = client.info("SEARCH")
            assert after["search_successful_requests_count"] == before["search_successful_requests_count"]
            assert after["search_failure_requests_count"] == before["search_failure_requests_count"] + 1

    @pytest.mark.parametrize("partial", ["yes", "no"])
    def test_sparse_oversized_replacement(self, partial):
        """A stale posting cannot revive an oversized, zero-padded field."""
        client = self.server.get_new_client()
        client.config_set("search.enable-partial-results", partial)
        self.Q = struct.pack("<If", 7, 2.0)
        client.execute_command("FT.CREATE", self.INDEX, "ON", "HASH",
                               "SCHEMA", "price", "NUMERIC", "vec", "SPARSE")
        for key in ("d:1", "d:2"):
            client.hset(key, mapping={"price": 1, "vec": struct.pack("<If", 7, 1)})
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, self.INDEX)
        assert len(self.knn(client)) == 2

        # The matching prefix alone would overflow, but this field is invalid.
        value = struct.pack("<If", 7, 3e38)
        value += b"".join(struct.pack("<If", i, 0) for i in range(8, 8 + 8192))
        thread, err = self._park_mutation(client, "HSET", "d:1", "vec", value)
        try:
            rows = self.knn(client)
            projected = self.projected_prices(client)
        finally:
            self._release(client, thread, err)
        assert projected[0] == 1
        assert projected[1::2] == [b"d:2"]
        assert [(key, float(d)) for key, d in rows] == [(b"d:2", -2)]
        assert self.knn(client) == rows

    def setup_json_index(self, client: Valkey, data_type="FLOAT32") -> bytes:
        """Indexes j:1..j:4 at [i, 0, 0, 0] and returns the origin query."""
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "JSON", "PREFIX", "1", "j:",
            "SCHEMA", "$.price", "AS", "price", "NUMERIC",
            "$.vec", "AS", "vec", "VECTOR", "FLAT", "6",
            "TYPE", data_type, "DIM", "4", "DISTANCE_METRIC", "L2")
        for i in range(1, 5):
            client.execute_command(
                "JSON.SET", f"j:{i}", "$",
                f'{{"price": {i}, "vec": [{i}, 0, 0, 0]}}')
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, self.INDEX)
        return struct.pack("<4e" if data_type == "FLOAT16" else "<4f",
                           0, 0, 0, 0)

    def json_knn(self, client: Valkey, query: bytes, *fields):
        """{key: fields} per row, in reply order."""
        result = client.execute_command(
            "FT.SEARCH", self.INDEX,
            "@price:[0 100]=>[KNN 4 @vec $q AS dist]", *fields,
            "DIALECT", "2", "PARAMS", "2", "q", query)
        return [(result[i], dict(zip(result[i + 1][::2], result[i + 1][1::2])))
                for i in range(1, len(result), 2)]

    @pytest.mark.parametrize("mutation", list(_JSON_WRITES))
    @pytest.mark.parametrize("returns_vector", [True, False])
    def test_knn_revalidates_json_vectors(self, mutation, returns_vector):
        """returns_vector=False makes revalidation fetch the vector itself."""
        client: Valkey = self.server.get_new_client()
        query = self.setup_json_index(client)
        fields = () if returns_vector else ("RETURN", "2", "dist", "price")
        thread, err = self._park_mutation(client, *_JSON_WRITES[mutation])
        try:
            rows = self.json_knn(client, query, *fields)
        finally:
            self._release(client, thread, err)
        assert [(k, float(f[b"dist"])) for k, f in rows] == (
            _JSON_KNN_EXPECTED[mutation])

    def test_knn_json_float16_keeps_the_returned_vector_text(self):
        """Converting the JSON text to FLOAT16 bytes for the distance must not
        replace the vector text in the reply."""
        client: Valkey = self.server.get_new_client()
        query = self.setup_json_index(client, "FLOAT16")
        thread, err = self._park_mutation(client, *_JSON_WRITES["vector"])
        try:
            rows = self.json_knn(client, query, "RETURN", "2", "dist", "vec")
        finally:
            self._release(client, thread, err)
        assert [(k, float(f[b"dist"]), f[b"vec"]) for k, f in rows] == [
            (b"j:2", 4, b"[2,0,0,0]"),
            (b"j:3", 9, b"[3,0,0,0]"),
            (b"j:4", 16, b"[4,0,0,0]"),
            (b"j:1", 25, b"[5,0,0,0]"),
        ]

    def test_hybrid_recomputes_a_moved_json_vector(self):
        """The VSIM arm parses the JSON text instead of reading it as raw
        bytes, so a moved vector is rescored rather than dropped."""
        client: Valkey = self.server.get_new_client()
        self.setup_json_index(client)
        during = self._hybrid_during_write(client, *_JSON_WRITES["vector"])
        # VSIM exposes L2 similarity 1 / (1 + distance).
        assert float(during[b"j:1"][b"vdist"]) == pytest.approx(1 / (1 + 25))
        assert during == self._hybrid_rows(client)

    def _hybrid_during_write(self, client, *write):
        """Run both arms on the old index, then allow the mutation to finish."""
        thread, err = self._park_mutation(client, *write)
        query_thread = None
        try:
            blocked_before = client.info("SEARCH").get(
                "search_text_query_blocked_count", 0)
            query_thread, out, query_err = run_in_thread(
                lambda: self._hybrid_rows(self.server.get_new_client()))
            # Ensure the arms searched the old index before releasing the write.
            waiters.wait_for_true(
                lambda: client.info("SEARCH").get(
                    "search_text_query_blocked_count", 0) > blocked_before,
                timeout=5)
        finally:
            self._release(client, thread, err)
            if query_thread is not None:
                query_thread.join()
        if query_err[0] is not None:
            raise query_err[0]
        return out[0]

    def _hybrid_rows(self, client: Valkey):
        """{key: fields} from FT.HYBRID.

        The VSIM arm yields its score under `vdist`, and a per-arm alias is
        attached only for documents that arm actually contributed. So a key
        present without `vdist` is one the vector arm dropped -- which the
        fused reply still carries, because the numeric SEARCH arm matches every
        document and fusion is a union.
        """
        reply = client.execute_command(
            "FT.HYBRID", self.INDEX,
            "SEARCH", "@price:[0 100]",
            "VSIM", "@vec", "$q", "KNN", "2", "K", "4",
            "YIELD_SCORE_AS", "vdist",
            "COMBINE", "RRF", "2", "WINDOW", "100",
            "LIMIT", "0", "100",
            "PARAMS", "2", "q", self.Q)
        rows = {}
        for rec in reply[1:]:
            fields = {rec[i]: rec[i + 1] for i in range(0, len(rec), 2)}
            rows[fields[b"__key"]] = fields
        return rows

    def test_a_vector_the_mutation_made_unusable_is_dropped(self):
        """A mutation that leaves the vector field present but the wrong length
        has no current distance, so the document leaves the reply.

        RecomputeDistance rejects the value on a size check, which is the only
        way it fails for a well-formed key: the field is there, it just no
        longer matches the index dimensions. Scoring the document on the
        distance the search computed against the vector it no longer holds
        would rank it somewhere it does not belong, so it is dropped -- the
        same answer the neighbouring branch gives when the field is missing
        altogether.
        """
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)
        before = self._hybrid_rows(client)
        assert sorted(before) == [b"d:1", b"d:2", b"d:3", b"d:4"]
        assert all(b"vdist" in r for r in before.values()), before

        # Three floats where the index wants four.
        thread, err = self._park_mutation(
            client, "HSET", "d:1", "price", "1", "vec", _vec(1.0, 0.0, 0.0))
        # Unlike the FT.SEARCH cases above, the query cannot simply be run
        # while the mutation is held: FT.HYBRID's ArmGate parks the whole
        # envelope until the mutation queue is quiescent, so it would block
        # until the client's deadline (see
        # test_fused_result_blocks_on_inflight_mutation). Start it, then let
        # the mutation through, so revalidation runs against the new value.
        qthread, out, qerr = run_in_thread(
            lambda: self._hybrid_rows(self.server.get_new_client()))
        self._release(client, thread, err)
        qthread.join()
        assert qerr[0] is None, qerr[0]

        during = out[0]
        assert b"vdist" not in during.get(b"d:1", {}), (
            f"the vector arm kept a document it cannot score, with the "
            f"pre-mutation distance: {during.get(b'd:1')}")
        for key in (b"d:2", b"d:3", b"d:4"):
            assert b"vdist" in during[key], (
                f"{key} was dropped from the vector arm too: {during}")

    def test_an_untouched_reply_is_left_alone(self):
        """With nothing in flight the reply is exactly what the search
        produced, in the order it produced it."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)
        rows = self.knn(client)
        assert [k for k, _ in rows] == [b"d:1", b"d:2", b"d:3", b"d:4"]
        assert [float(d) for _, d in rows] == [1.0, 4.0, 9.0, 16.0]

    # -------- VECTOR_RANGE: membership is re-checked on the current vector --
    #
    # A VECTOR_RANGE reply re-checks a mutated document's predicate while its
    # content is fetched, like any other filter. The range test there has to
    # read the vector the document holds now: the index still holds the old
    # one, and is not safe to read outside the search's reader lock anyway.

    def vr_rows(self, client: Valkey, query: str, *extra):
        """Return (key, fields) rows in reply order for a range query."""
        result = client.execute_command(
            "FT.SEARCH", self.INDEX, query, *extra,
            "DIALECT", "2", "PARAMS", "2", "q", self.Q)
        rows = []
        for i in range(1, len(result), 2):
            fields = {result[i + 1][j]: result[i + 1][j + 1]
                      for j in range(0, len(result[i + 1]), 2)}
            rows.append((result[i], fields))
        return rows

    def vr(self, client: Valkey):
        """Keys of a content-returning VECTOR_RANGE reply. Radius 5 around
        the origin takes the documents at 1 and 4."""
        result = client.execute_command(
            "FT.SEARCH", self.INDEX, "@vec:[VECTOR_RANGE 5 $q]",
            "RETURN", "1", "price",
            "DIALECT", "2", "PARAMS", "2", "q", self.Q)
        return sorted(result[i] for i in range(1, len(result), 2))

    def test_vector_range_drops_a_document_that_left_the_range(self):
        """d:1 is in range, then its vector moves far away. A reply taken
        while the index still holds the old vector must leave it out."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)
        assert self.vr(client) == [b"d:1", b"d:2"]

        thread, err = self._park_mutation(
            client, "HSET", "d:1", "vec", _vec(99.0, 0, 0, 0))
        during = self.vr(client)
        self._release(client, thread, err)

        assert during == self.vr(client) == [b"d:2"]

    def test_vector_range_drops_a_document_whose_vector_is_gone(self):
        """A document whose vector field was deleted has no vector that could
        be in range."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        thread, err = self._park_mutation(client, "HDEL", "d:1", "vec")
        during = self.vr(client)
        self._release(client, thread, err)

        assert during == self.vr(client) == [b"d:2"]

    def test_vector_range_keeps_a_document_that_moved_within_the_range(self):
        """The control: a document that moved but is still in range stays."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        thread, err = self._park_mutation(
            client, "HSET", "d:2", "vec", _vec(0.5, 0, 0, 0))
        during = self.vr(client)
        self._release(client, thread, err)

        assert during == self.vr(client) == [b"d:1", b"d:2"]

    def test_vector_range_yields_the_recomputed_distance(self):
        """A vector moving within the radius refreshes its distance and order."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        def query():
            rows = self.vr_rows(
                client,
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist}",
                "RETURN", "1", "dist", "SORTBY", "dist", "ASC")
            return [(key, round(float(fields[b"dist"]), 4))
                    for key, fields in rows]

        assert query() == [(b"d:1", 1.0), (b"d:2", 4.0)]
        thread, err = self._park_mutation(
            client, "HSET", "d:2", "vec", _vec(0.5, 0, 0, 0))
        during = query()
        self._release(client, thread, err)
        after = query()

        assert during == after == [(b"d:2", 0.25), (b"d:1", 1.0)]

    def test_aggregate_vector_range_yields_recomputed_distance(self):
        """Synthetic-only aggregate rows use the current distance and order."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        def query():
            result = client.execute_command(
                "FT.AGGREGATE", self.INDEX,
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist}",
                "PARAMS", "2", "q", self.Q,
                "LOAD", "2", "@__key", "@dist",
                "SORTBY", "2", "@dist", "ASC", "DIALECT", "2")
            rows = []
            for row in result[1:]:
                fields = {row[i]: row[i + 1]
                          for i in range(0, len(row), 2)}
                rows.append((fields[b"__key"],
                             round(float(fields[b"dist"]), 4)))
            return rows

        assert query() == [(b"d:1", 1.0), (b"d:2", 4.0)]
        thread, err = self._park_mutation(
            client, "HSET", "d:2", "vec", _vec(0.5, 0, 0, 0))
        during = query()
        self._release(client, thread, err)
        after = query()

        assert during == after == [(b"d:2", 0.25), (b"d:1", 1.0)]

    def test_vector_range_or_survivor_loses_stale_distance(self):
        """An OR-only survivor outside the current radius has no distance."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        def query():
            rows = self.vr_rows(
                client,
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist} | "
                "@price:[2 2]",
                "RETURN", "1", "dist", "SORTBY", "dist", "ASC")
            return [
                (key, round(float(fields[b"dist"]), 4)
                 if b"dist" in fields else None)
                for key, fields in rows
            ]

        assert query() == [(b"d:1", 1.0), (b"d:2", 4.0)]
        thread, err = self._park_mutation(
            client, "HSET", "d:2", "vec", _vec(99.0, 0, 0, 0))
        during = query()
        self._release(client, thread, err)
        after = query()

        assert during == after == [(b"d:1", 1.0), (b"d:2", None)]

    def test_vector_range_or_survivor_gains_current_distance(self):
        """An OR-only survivor entering the radius gains its fresh distance."""
        client: Valkey = self.server.get_new_client()
        self.setup_index(client)

        def query():
            rows = self.vr_rows(
                client,
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist} | "
                "@price:[3 3]",
                "RETURN", "1", "dist", "SORTBY", "dist", "ASC")
            return [
                (key, round(float(fields[b"dist"]), 4)
                 if b"dist" in fields else None)
                for key, fields in rows
            ]

        assert query() == [
            (b"d:1", 1.0), (b"d:2", 4.0), (b"d:3", None)]
        thread, err = self._park_mutation(
            client, "HSET", "d:3", "vec", _vec(0.5, 0, 0, 0))
        during = query()
        self._release(client, thread, err)
        after = query()

        assert during == after == [
            (b"d:3", 0.25), (b"d:1", 1.0), (b"d:2", 4.0)]

    def test_vector_range_json_yields_the_recomputed_distance(self):
        """JSON vector conversion also refreshes yielded distance and order."""
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "JSON", "PREFIX", "1", "j:",
            "SCHEMA", "$.price", "AS", "price", "NUMERIC",
            "$.vec", "AS", "vec", "VECTOR", "FLAT", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2")
        for i in range(1, 5):
            client.execute_command(
                "JSON.SET", f"j:{i}", "$",
                f'{{"price":{i},"vec":[{float(i)},0,0,0]}}')
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, self.INDEX)

        def query():
            rows = self.vr_rows(
                client,
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist}",
                "RETURN", "1", "dist", "SORTBY", "dist", "ASC")
            return [(key, round(float(fields[b"dist"]), 4))
                    for key, fields in rows]

        assert query() == [(b"j:1", 1.0), (b"j:2", 4.0)]
        thread, err = self._park_mutation(
            client, "JSON.SET", "j:2", "$.vec", "[0.5,0,0,0]")
        during = query()
        self._release(client, thread, err)
        after = query()

        assert during == after == [(b"j:2", 0.25), (b"j:1", 1.0)]

    def test_vector_range_json_drops_a_document_that_left_the_range(self):
        """The same for JSON, whose vector is fetched as text and has to be
        converted the way ingestion converts it."""
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", self.INDEX, "ON", "JSON", "PREFIX", "1", "j:",
            "SCHEMA", "$.price", "AS", "price", "NUMERIC",
            "$.vec", "AS", "vec", "VECTOR", "FLAT", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2")
        for i in range(1, 5):
            client.execute_command(
                "JSON.SET", f"j:{i}", "$",
                f'{{"price": {i}, "vec": [{i}, 0, 0, 0]}}')
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, self.INDEX)
        assert self.vr(client) == [b"j:1", b"j:2"]

        thread, err = self._park_mutation(
            client, "JSON.SET", "j:1", "$.vec", "[99, 0, 0, 0]")
        during = self.vr(client)
        self._release(client, thread, err)

        assert during == self.vr(client) == [b"j:2"]


class TestVectorRangeMutationRescoreCluster(
        ValkeySearchClusterTestCaseDebugMode):
    """Remote shards preserve aggregate distance revalidation through fanout."""

    def append_startup_args(self, args: dict[str, str]) -> dict[str, str]:
        args = super().append_startup_args(args)
        args["search.writer-threads"] = "2"
        args["search.reader-threads"] = "4"
        return args

    def test_remote_aggregate_yields_recomputed_distance(self):
        cluster = self.new_cluster_client()
        assert cluster.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "r:",
            "SCHEMA", "vec", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "L2") == b"OK"
        primaries = [self.client_for_primary(i)
                     for i in range(len(self.replication_groups))]
        tag = find_local_key(primaries[1], "vr-rescore-owner-")
        near = f"r:{{{tag}}}:near"
        moved = f"r:{{{tag}}}:moved"
        primaries[1].hset(near, mapping={"vec": _vec(1.0, 0, 0, 0)})
        primaries[1].hset(moved, mapping={"vec": _vec(2.0, 0, 0, 0)})
        for primary in primaries:
            IndexingTestHelper.wait_for_indexing_complete_on_node(
                primary, "idx")

        def query():
            result = primaries[0].execute_command(
                "FT.AGGREGATE", "idx",
                "@vec:[VECTOR_RANGE 5 $q]=>{$yield_distance_as: dist}",
                "PARAMS", "2", "q", _vec(0.0, 0, 0, 0),
                "LOAD", "2", "@__key", "@dist",
                "SORTBY", "2", "@dist", "ASC", "DIALECT", "2")
            rows = []
            for row in result[1:]:
                fields = {row[i]: row[i + 1]
                          for i in range(0, len(row), 2)}
                rows.append((fields[b"__key"].decode(),
                             round(float(fields[b"dist"]), 4)))
            return rows

        assert query() == [(near, 1.0), (moved, 4.0)]
        primaries[1].execute_command(
            "FT._DEBUG", "PAUSEPOINT", "SET", "mutation_processing")
        thread, _, err = run_in_thread(
            lambda: self.client_for_primary(1).execute_command(
                "HSET", moved, "vec", _vec(0.5, 0, 0, 0)))
        waiters.wait_for_true(
            lambda: primaries[1].execute_command(
                "FT._DEBUG", "PAUSEPOINT", "TEST",
                "mutation_processing") >= 1,
            timeout=5)
        during = query()
        primaries[1].execute_command(
            "FT._DEBUG", "PAUSEPOINT", "RESET", "mutation_processing")
        thread.join()
        assert err[0] is None
        for primary in primaries:
            IndexingTestHelper.wait_for_indexing_complete_on_node(
                primary, "idx")
        after = query()

        assert during == after == [(moved, 0.25), (near, 1.0)]
