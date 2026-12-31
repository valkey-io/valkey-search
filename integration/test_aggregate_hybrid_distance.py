import struct

import pytest
from valkey.client import Valkey
from valkey.exceptions import ResponseError
from valkey_search_test_case import ValkeySearchTestCaseBase
from valkeytestframework.conftest import resource_port_tracker


def _vec(*values) -> bytes:
    return struct.pack(f"<{len(values)}f", *values)


class TestAggregateHybridDistance(ValkeySearchTestCaseBase):
    """
    FT.AGGREGATE must report the KNN distance in the `AS <alias>` column.

    For a hybrid `text=>[KNN ...]` query the alias column must not carry the
    BM25 text relevance (issue #1410); it reports the distance, as the
    equivalent FT.SEARCH and the pure-vector `*=>[KNN ...]` aggregate do. The
    corpus below puts distance order and relevance order in opposition so the
    two values can never be confused.
    """

    # doc key -> (title, x coordinate, squared L2 distance from the query)
    DOCS = [
        ("doc:1", "hello hello hello hello", 0.0, 0.0),
        ("doc:2", "hello world of many other words here to dilute", 1.0, 1.0),
        ("doc:3", "hello hello there", 2.0, 4.0),
        ("doc:4", "hello a b c d e f g h i j k l m n o p", 3.0, 9.0),
    ]

    QUERY_VECTOR = _vec(0.0, 0.0, 0.0)

    def _populate(self, client: Valkey):
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "doc:",
            "SCHEMA",
            "title", "TEXT",
            # Field names that spell a PARAMS clause inside a LOAD.
            "PARAMS", "TAG", "2", "TAG", "alias", "TAG", "wrong", "TAG",
            "vec", "VECTOR", "HNSW", "6",
            "TYPE", "FLOAT32", "DIM", "3", "DISTANCE_METRIC", "L2",
        ) == b"OK"

        for key, title, x, _distance in self.DOCS:
            assert client.execute_command(
                "HSET", key, "title", title, "vec", _vec(x, 0.0, 0.0),
            ) == 2

    @staticmethod
    def _distances_by_key(reply) -> dict:
        """Map __key -> float(mydist) from an FT.AGGREGATE reply."""
        by_key = {}
        for row in reply[1:]:
            fields = dict(zip(row[::2], row[1::2]))
            by_key[fields[b"__key"].decode()] = float(fields[b"mydist"])
        return by_key

    def test_hybrid_text_knn_aggregate_reports_distance(self):
        client: Valkey = self.server.get_new_client()
        self._populate(client)

        expected = {key: distance for key, _t, _x, distance in self.DOCS}

        # Control: a pure-vector aggregate reports the true distances. This is
        # the boundary of the defect -- only the hybrid text shape is wrong.
        pure_vector = client.execute_command(
            "FT.AGGREGATE", "idx", "*=>[KNN 4 @vec $q AS mydist]",
            "LOAD", "2", "@__key", "@mydist",
            "PARAMS", "2", "q", self.QUERY_VECTOR,
            "DIALECT", "2",
        )
        assert self._distances_by_key(pure_vector) == expected

        # Control: FT.SEARCH over the hybrid query reports the true distances.
        search = client.execute_command(
            "FT.SEARCH", "idx", "@title:hello=>[KNN 4 @vec $q AS mydist]",
            "RETURN", "1", "mydist",
            "PARAMS", "2", "q", self.QUERY_VECTOR,
            "DIALECT", "2",
        )
        search_distances = {
            search[i].decode(): float(dict(
                zip(search[i + 1][::2], search[i + 1][1::2])
            )[b"mydist"])
            for i in range(1, len(search), 2)
        }
        assert search_distances == expected

        # The same query through FT.AGGREGATE reports the distance in the
        # alias, not the BM25 text relevance.
        hybrid = client.execute_command(
            "FT.AGGREGATE", "idx", "@title:hello=>[KNN 4 @vec $q AS mydist]",
            "LOAD", "2", "@__key", "@mydist",
            "PARAMS", "2", "q", self.QUERY_VECTOR,
            "DIALECT", "2",
        )
        assert self._distances_by_key(hybrid) == expected

    def test_param_alias_names_the_distance_column(self):
        """`AS $alias` names the column every stage reads, wherever PARAMS is."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        expected = {key: distance for key, _t, _x, distance in self.DOCS}

        def aggregate(*stages, params_first=False, params=("alias", "mydist"),
                      query="*=>[KNN 4 @vec $q AS $alias]"):
            params = ["PARAMS", str(2 + len(params)), "q", self.QUERY_VECTOR,
                      *params]
            return client.execute_command(
                "FT.AGGREGATE", "idx", query,
                *(params if params_first else []), *stages,
                *([] if params_first else params), "DIALECT", "2",
            )

        def rows(reply):
            return [dict(zip(row[::2], row[1::2])) for row in reply[1:]]

        for params_first in (False, True):
            run = lambda *stages: aggregate(*stages, params_first=params_first)
            assert self._distances_by_key(run("LOAD", "1", "@__key")) == expected
            assert self._distances_by_key(
                run("LOAD", "2", "@__key", "@mydist")) == expected
            filtered = run("LOAD", "1", "@__key", "FILTER", "@mydist < 2")
            assert self._distances_by_key(filtered) == {"doc:1": 0.0,
                                                        "doc:2": 1.0}
            # A real field read before the alias still resolves to the field.
            mixed = run("APPLY", "upper(@title)", "AS", "t",
                        "FILTER", "@mydist > 2", "LOAD", "1", "@__key")
            assert self._distances_by_key(mixed) == {"doc:3": 4.0,
                                                     "doc:4": 9.0}
            ordered = run("SORTBY", "2", "@mydist", "DESC")
            assert [float(r[b"mydist"]) for r in rows(ordered)] == [
                9.0, 4.0, 1.0, 0.0]
            doubled = run("APPLY", "@mydist * 2", "AS", "dbl")
            assert sorted(float(r[b"dbl"]) for r in rows(doubled)) == [
                0.0, 2.0, 8.0, 18.0]
            grouped = run("GROUPBY", "1", "@mydist",
                          "REDUCE", "COUNT", "0", "AS", "c")
            assert sorted(float(r[b"mydist"]) for r in rows(grouped)) == [
                0.0, 1.0, 4.0, 9.0]
            with pytest.raises(ResponseError, match="`nosuch` does not exist"):
                run("FILTER", "@nosuch < 2")

        # PARAMS as text inside the query, inside an expression and as an
        # APPLY name is not the PARAMS clause.
        reply = aggregate(
            "APPLY", "'PARAMS 2 alias wrong'", "AS", "PARAMS",
            "FILTER", "@mydist < 2", "LOAD", "1", "@__key",
            query="(-@title:PARAMS)=>[KNN 4 @vec $q AS $alias]")
        assert self._distances_by_key(reply) == {"doc:1": 0.0, "doc:2": 1.0}

        # Also when a stage reads the alias's intended name.
        for stages in (("LOAD", "1", "@__key"), ("FILTER", "@mydist < 2")):
            with pytest.raises(ResponseError) as e:
                aggregate(*stages, params=())
            assert str(e.value) == ("Error parsing vector similarity "
                                    "parameters: Parameter alias not found.")

    def test_param_alias_ignores_params_inside_clause_arguments(self):
        """A field named PARAMS inside a clause is not the PARAMS clause.

        Taking it for one rebinds the alias: to `wrong`, which leaves the
        distance column unnamed for FILTER, or to `__key`, which collides with
        the key column. Every pipeline must behave as the literal `AS mydist`.
        """
        client: Valkey = self.server.get_new_client()
        self._populate(client)

        def run(literal, stages, params_first):
            params = (["PARAMS", "2", "q", self.QUERY_VECTOR] if literal else
                      ["PARAMS", "4", "q", self.QUERY_VECTOR,
                       "alias", "mydist"])
            query = f"*=>[KNN 4 @vec $q AS {'mydist' if literal else '$alias'}]"
            try:
                reply = client.execute_command(
                    "FT.AGGREGATE", "idx", query,
                    *(params if params_first else []), *stages,
                    *([] if params_first else params),
                    *([] if "DIALECT" in stages else ["DIALECT", "2"]))
            except ResponseError as e:
                return str(e)
            if "WITHCURSOR" in stages:
                # Only the first page is comparable: the cursor id differs.
                reply, cursor = reply
                client.execute_command("FT.CURSOR", "DEL", "idx", cursor)
            # Field order within a row is not fixed.
            assert all(len(r) % 2 == 0 for r in reply[1:])
            return sorted((sorted(zip(r[::2], r[1::2]), key=repr)
                           for r in reply[1:]), key=repr)

        pipelines = [
            ("LOAD", "4", "PARAMS", "2", "alias", "wrong",
             "FILTER", "@mydist < 2"),
            ("LOAD", "4", "PARAMS", "2", "alias", "__key"),
            # Each clause is skipped by its arity, so PARAMS still follows.
            ("LOAD", "1", "@__key", "APPLY", "@mydist * 2", "AS", "dbl",
             "GROUPBY", "1", "@dbl", "REDUCE", "COUNT", "0", "AS", "c",
             "SORTBY", "2", "@dbl", "DESC", "MAX", "3", "LIMIT", "0", "2"),
            # Flags and one-argument clauses ahead of PARAMS.
            ("DIALECT", "2", "TIMEOUT", "5000", "SLOP", "1", "INORDER",
             "VERBATIM", "SCORER", "BM25STD", "ADDSCORES",
             "FILTER", "@mydist < 2"),
            # `LOAD *` takes no count, and a later LOAD can still hold a decoy.
            ("LOAD", "*", "LOAD", "4", "PARAMS", "2", "alias", "wrong",
             "FILTER", "@mydist < 2"),
            # A reducer without AS must not take PARAMS for its alias.
            ("LOAD", "4", "PARAMS", "2", "alias", "wrong",
             "GROUPBY", "1", "@mydist", "REDUCE", "COUNT", "0",
             "REDUCE", "SUM", "1", "@mydist"),
            ("LOAD", "2", "@__key", "@mydist", "SORTBY", "2", "@mydist", "ASC",
             "WITHCURSOR", "COUNT", "2", "MAXIDLE", "10000"),
        ]
        for stages in pipelines:
            for params_first in (True, False):
                expected = run(True, stages, params_first)
                assert isinstance(expected, list) and expected
                assert run(False, stages, params_first) == expected
        assert len(run(False, pipelines[0], True)) == 2

    def test_params_after_the_clauses_that_use_them(self):
        """PARAMS is read first, so a `$name` in an earlier clause resolves."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)

        def column(rows, name):
            return sorted(dict(zip(r[::2], r[1::2]))[name] for r in rows)

        reply = client.execute_command(
            "FT.AGGREGATE", "idx", "*=>[KNN 4 @vec $q AS mydist]",
            "APPLY", "@mydist * $k", "AS", "scaled",
            "PARAMS", "4", "q", self.QUERY_VECTOR, "k", "10", "DIALECT", "2")
        assert [float(v) for v in column(reply[1:], b"scaled")] == [
            0.0, 10.0, 40.0, 90.0]

        def hybrid(*suffix):
            return client.execute_command(
                "FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec", "$q",
                *suffix)[1:]

        params = ("PARAMS", "4", "q", self.QUERY_VECTOR, "alias", "right")
        assert column(hybrid("APPLY", "$alias", "AS", "a", *params),
                      b"a") == [b"right"] * 4
        # Fields that spell a PARAMS clause inside a LOAD are not one.
        assert column(hybrid(*params, "LOAD", "4", "PARAMS", "2", "alias",
                             "wrong", "APPLY", "$alias", "AS", "a"),
                      b"a") == [b"right"] * 4
        # LOCALONLY is read ahead of the clause and of PARAMS.
        assert column(hybrid("LOCALONLY", "APPLY", "$alias", "AS", "a",
                             *params), b"a") == [b"right"] * 4

    def test_param_alias_names_the_distance_column_on_json(self):
        """`AS $alias` names the distance column on a JSON index too."""
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "jidx", "ON", "JSON", "PREFIX", "1", "j:", "SCHEMA",
            "$.vec", "AS", "vec", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
            "DIM", "3", "DISTANCE_METRIC", "L2") == b"OK"
        for key, _title, x, _distance in self.DOCS:
            assert client.execute_command(
                "JSON.SET", key.replace("doc:", "j:"), "$",
                f'{{"vec": [{x}, 0, 0]}}') == b"OK"
        params = ("PARAMS", "4", "q", self.QUERY_VECTOR, "alias", "mydist")
        stages = ("SORTBY", "2", "@mydist", "ASC")
        for args in ((*params, *stages), (*stages, *params)):
            reply = client.execute_command(
                "FT.AGGREGATE", "jidx", "*=>[KNN 4 @vec $q AS $alias]", *args,
                "DIALECT", "2")
            assert [float(dict(zip(r[::2], r[1::2]))[b"mydist"])
                    for r in reply[1:]] == [0.0, 1.0, 4.0, 9.0]

    def test_params_errors_in_argument_order(self):
        """A malformed clause ahead of a bad PARAMS is reported first.

        Redis does the same for malformed arguments. FT.AGGREGATE reads its
        query string before its clauses, but a bad PARAMS still beats a bad
        query string, as in Redis. A stage that fails on its meaning, such as
        an unknown field, is reported before a later bad PARAMS; Redis
        reports the PARAMS error there.
        """
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        limit = ("Error parsing value for the parameter `LIMIT` - `a` is not a "
                 "valid numeric value")
        params = ("Error parsing value for the parameter `PARAMS` - Parameter "
                  "count must be an even number.")
        hybrid = ("FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec", "$q")
        bad_limit = ("LIMIT", "a", "b")
        bad_params = ("PARAMS", "1", "x")
        for command, error in [
            (("FT.SEARCH", "idx", "*", *bad_limit, *bad_params), limit),
            (("FT.SEARCH", "idx", "*", *bad_params, *bad_limit), params),
            (("FT.AGGREGATE", "idx", "*", *bad_limit, *bad_params), limit),
            (("FT.AGGREGATE", "idx", "*", *bad_params, *bad_limit), params),
            (("FT.AGGREGATE", "idx", "@nosuch:[1 2]", *bad_params), params),
            (("FT.AGGREGATE", "idx", "*", "FILTER", "@zz > 1", *bad_params),
             "Error parsing value for the parameter `FILTER` - Index field "
             "`zz` does not exist;  near position 1"),
            ((*hybrid, *bad_limit, *bad_params), limit),
            ((*hybrid, *bad_params, *bad_limit), params),
        ]:
            with pytest.raises(ResponseError) as e:
                client.execute_command(*command)
            assert str(e.value) == error, command

    def test_search_params_after_return_fields_that_spell_params(self):
        """FT.SEARCH rejects a repeated parameter, so a misread RETURN errors."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        reply = client.execute_command(
            "FT.SEARCH", "idx", "*=>[KNN 4 @vec $q AS mydist]",
            "RETURN", "4", "PARAMS", "2", "q", "mydist",
            "SORTBY", "mydist", "PARAMS", "2", "q", self.QUERY_VECTOR,
            "DIALECT", "2")
        assert reply[0] == 4
        assert reply[1::2] == [b"doc:1", b"doc:2", b"doc:3", b"doc:4"]

    def test_hybrid_rejects_repeated_params(self):
        """FT.HYBRID is new in 1.3.0, so a second PARAMS is always an error.

        The text is FT.SEARCH's; Redis 8.4 FT.HYBRID words it
        `PARAMS: Argument specified multiple times`.
        """
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        for first in (("PARAMS", "2", "q", self.QUERY_VECTOR),
                      ("PARAMS", "0")):
            with pytest.raises(ResponseError) as e:
                client.execute_command(
                    "FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec",
                    "$q", *first, "PARAMS", "2", "q", self.QUERY_VECTOR)
            assert str(e.value) == (
                "Error parsing value for the parameter `PARAMS` - Multiple "
                "PARAMS are not allowed. Parameters can be defined only once")

    def test_hybrid_params_ahead_of_localonly_after_a_clause(self):
        """LOCALONLY after an aggregate clause is unexpected, as before."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        with pytest.raises(ResponseError) as e:
            client.execute_command(
                "FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec", "$q",
                "PARAMS", "2", "q", self.QUERY_VECTOR, "LOCALONLY")
        assert str(e.value) == "Unexpected argument `LOCALONLY`"

    def test_param_alias_from_a_second_params_below_1_3(self):
        """Below 1.3.0 a second PARAMS is merged, and can name the alias."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)
        release = client.execute_command(
            "CONFIG", "GET", "search.emulate-release")[1]
        client.execute_command("CONFIG", "SET", "search.emulate-release",
                               "1.2.0")
        try:
            reply = client.execute_command(
                "FT.AGGREGATE", "idx", "*=>[KNN 4 @vec $q AS $alias]",
                "PARAMS", "2", "q", self.QUERY_VECTOR,
                "PARAMS", "2", "alias", "mydist",
                "SORTBY", "2", "@mydist", "ASC", "DIALECT", "2")
        finally:
            client.execute_command("CONFIG", "SET", "search.emulate-release",
                                   release)
        assert [float(dict(zip(r[::2], r[1::2]))[b"mydist"])
                for r in reply[1:]] == [0.0, 1.0, 4.0, 9.0]

    def test_hybrid_dialect_after_a_clause_is_range_checked(self):
        """DIALECT after an aggregate clause is checked as one ahead of it."""
        client: Valkey = self.server.get_new_client()
        self._populate(client)

        def hybrid(*suffix):
            return client.execute_command(
                "FT.HYBRID", "idx", "SEARCH", "hello", "VSIM", "@vec", "$q",
                *suffix, "PARAMS", "2", "q", self.QUERY_VECTOR)

        limit = ("LIMIT", "0", "10")
        for suffix in (("DIALECT", "99", *limit), (*limit, "DIALECT", "99")):
            with pytest.raises(ResponseError) as e:
                hybrid(*suffix)
            assert str(e.value) == (
                "DIALECT requires a non negative integer >=2 and <= 2"), suffix
        hybrid(*limit, "DIALECT", "2")
