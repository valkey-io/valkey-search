"""
FT.SEARCH ... WITHSCORES EXPLAINSCORE: each score element becomes
[score, explanation], where an explanation node with children is
[line, [children...]] and a leaf is its bare line.

The expected trees are the 8.6 reference implementation's replies for the same
indexes, documents and queries, verbatim.
"""

import pytest
from valkey import ResponseError
from valkey.client import Valkey
from valkey.cluster import ValkeyCluster
from valkey_search_test_case import (
    ValkeySearchClusterTestCase,
    ValkeySearchTestCaseBase,
)
from valkeytestframework.conftest import resource_port_tracker
from utils import IndexingTestHelper

from test_scoring import SCORE_ABS_TOL, _vec, load


IDX_PRODUCTS = [
    "FT.CREATE", "products", "ON", "HASH", "PREFIX", "1", "product:",
    "SCHEMA", "title", "TEXT", "color", "TAG", "price", "NUMERIC",
]
PRODUCTS = {
    "1": {"title": "red running shoes", "color": "red", "price": 80},
    "2": {"title": "trail running shoes", "color": "blue", "price": 120},
    "3": {"title": "blue rain jacket", "color": "blue", "price": 150},
    "4": {"title": "wool socks", "color": "red", "price": 15},
}
PRODUCT_DOCS = {f"product:{k}": v for k, v in PRODUCTS.items()}

IDX_BOOSTED = [
    "FT.CREATE", "boosted", "ON", "HASH", "PREFIX", "1", "b:",
    "SCORE", "0.5", "SCORE_FIELD", "boost", "SCHEMA", "title", "TEXT", "NOSTEM",
]
BOOSTED = {
    "b:1": {"title": "red shoes", "boost": "0.25"},
    "b:2": {"title": "red socks"},
}

IDX_VECS = [
    "FT.CREATE", "vecs", "ON", "HASH", "PREFIX", "1", "v:",
    "SCHEMA", "title", "TEXT", "NOSTEM",
    "vec", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
    "DISTANCE_METRIC", "L2",
]
VECS = {
    "v:0": {"title": "red shoes", "vec": _vec(1.0, 1.0)},
    "v:1": {"title": "red", "vec": _vec(2.0, 2.0)},
    "v:2": {"title": "blue", "vec": _vec(0.0, 0.0)},
}
KNN_PARAMS = ["PARAMS", "2", "B", _vec(1.0, 1.0), "DIALECT", "2"]


def leaf(term, score, idf, doc_len, avg, weight="1.00", f="1.00"):
    return (f"{term}: ({score} = Weight {weight} * IDF {idf} * (F {f} * "
            f"(k1 1.2 + 1)) / (F {f} + k1 1.2 * (1 - b 0.75 + b 0.75 * "
            f"Doc Len {doc_len} / Average Doc Len {avg})))")


def root(words, children, doc_score="1.00"):
    return [f"Final BM25 : words BM25 {words} * document score {doc_score}",
            children]


def group(children_sum, children, weight="1.00"):
    return [f"(Weight {weight} * children BM25 {children_sum})", children]


IRRELEVANT = "Irrelevant token -> score is 0"

# Products: N=4, average doc length 2.75. idf 0.69 for a word in 2 docs, 1.20
# for a word in 1.
RUNNING_1 = leaf("running", "0.67", "0.69", 3, "2.75")
SHOES_1 = leaf("shoes", "0.67", "0.69", 3, "2.75")
STEM_RUNNING = group("1.34", [RUNNING_1, leaf("+run", "0.67", "0.69", 3, "2.75")])

# (query args, {key: (score, explanation)}) for the products index.
PRODUCT_CASES = [
    (["running"], {
        "1": (1.336587, root("1.34", [STEM_RUNNING])),
        "2": (1.336587, root("1.34", [STEM_RUNNING])),
    }),
    (["running", "VERBATIM"], {
        "1": (0.668293, root("0.67", [RUNNING_1])),
        "2": (0.668293, root("0.67", [RUNNING_1])),
    }),
    (["red|trail", "VERBATIM"], {
        "1": (1.160802, root("1.16", [group(
            "1.16", [leaf("red", "1.16", "1.20", 3, "2.75")])])),
        "2": (1.160802, root("1.16", [group(
            "1.16", [leaf("trail", "1.16", "1.20", 3, "2.75")])])),
    }),
    (["shoes @color:{red}", "VERBATIM"], {
        "1": (1.336587, root("1.34", [group(
            "1.34", [SHOES_1, leaf("red", "0.67", "0.69", 3, "2.75")])])),
    }),
    (["@color:{red|blue}"], {
        "4": (0.780194, root("0.78", [group(
            "0.78", [leaf("red", "0.78", "0.69", 2, "2.75")])])),
        "1": (0.668293, root("0.67", [group(
            "0.67", [leaf("red", "0.67", "0.69", 3, "2.75")])])),
        "2": (0.668293, root("0.67", [group(
            "0.67", [leaf("blue", "0.67", "0.69", 3, "2.75")])])),
        "3": (0.668293, root("0.67", [group(
            "0.67", [leaf("blue", "0.67", "0.69", 3, "2.75")])])),
    }),
    (["running @price:[0 100]", "VERBATIM"], {
        "1": (0.668293, root("0.67", [group("0.67", [RUNNING_1, IRRELEVANT])])),
    }),
    (["(running shoes)=>{$weight:2}", "VERBATIM"], {
        "1": (2.673173, root("2.67", [group(
            "1.34", [RUNNING_1, SHOES_1], weight="2.00")])),
        "2": (2.673173, root("2.67", [group(
            "1.34", [RUNNING_1, SHOES_1], weight="2.00")])),
    }),
    (["@title:(running)=>{$weight:3} shoes", "VERBATIM"], {
        "1": (2.673173, root("2.67", [group("2.67", [
            leaf("running", "2.00", "0.69", 3, "2.75", weight="3.00"),
            SHOES_1])])),
        "2": (2.673173, root("2.67", [group("2.67", [
            leaf("running", "2.00", "0.69", 3, "2.75", weight="3.00"),
            SHOES_1])])),
    }),
    # An expansion of one indexed word is that word alone.
    (["ra*"], {
        "3": (1.160802, root("1.16", [leaf("rain", "1.16", "1.20", 3, "2.75")])),
    }),
    (["*"], {
        "4": (1.125581, root("1.13", [leaf("*", "1.13", "1.00", 2, "2.75")])),
        "1": (0.964143, root("0.96", [leaf("*", "0.96", "1.00", 3, "2.75")])),
        "2": (0.964143, root("0.96", [leaf("*", "0.96", "1.00", 3, "2.75")])),
        "3": (0.964143, root("0.96", [leaf("*", "0.96", "1.00", 3, "2.75")])),
    }),
]

BOOSTED_CASES = [
    (["red"], {
        "b:2": (0.091161, root("0.18", [leaf("red", "0.18", "0.18", 2, "2.00")],
                               doc_score="0.50")),
        "b:1": (0.045580, root("0.18", [leaf("red", "0.18", "0.18", 2, "2.00")],
                               doc_score="0.25")),
    }),
]

VEC_CASES = [
    # The KNN clause scores nothing and sits beside the filter.
    (["(red)=>[KNN 2 @vec $B]", *KNN_PARAMS], {
        "v:1": (0.523548, root("0.52", [group("0.52", [
            IRRELEVANT, leaf("red", "0.52", "0.47", 1, "1.33")])])),
        "v:0": (0.390192, root("0.39", [group("0.39", [
            IRRELEVANT, leaf("red", "0.39", "0.47", 2, "1.33")])])),
    }),
    (["*=>[KNN 2 @vec $B]", *KNN_PARAMS], {
        "v:0": (0.0, root("0.00", [IRRELEVANT])),
        "v:1": (0.0, root("0.00", [IRRELEVANT])),
    }),
]


def _decode(value):
    if isinstance(value, list):
        return [_decode(v) for v in value]
    return value.decode() if isinstance(value, bytes) else value


def explain(client, index, *query):
    """Runs FT.SEARCH ... WITHSCORES EXPLAINSCORE NOCONTENT; returns
    {key: (score, explanation)} in reply order."""
    res = _decode(client.execute_command(
        "FT.SEARCH", index, *query, "WITHSCORES", "EXPLAINSCORE", "NOCONTENT"))
    out = {res[i]: (float(res[i + 1][0]), res[i + 1][1])
           for i in range(1, len(res), 2)}
    assert len(out) == res[0]
    return out


def check(got, expected):
    assert got.keys() == expected.keys()
    for key, (score, tree) in expected.items():
        assert got[key][0] == pytest.approx(score, abs=SCORE_ABS_TOL), key
        assert got[key][1] == tree, key


class TestExplainScore(ValkeySearchTestCaseBase):

    def test_matches_reference(self):
        client = self.server.get_new_client()
        load(client, IDX_PRODUCTS, PRODUCT_DOCS)
        load(client, IDX_BOOSTED, BOOSTED)
        load(client, IDX_VECS, VECS)
        for query, expected in PRODUCT_CASES:
            check(explain(client, "products", *query),
                  {f"product:{k}": v for k, v in expected.items()})
        for query, expected in BOOSTED_CASES:
            check(explain(client, "boosted", *query), expected)
        for query, expected in VEC_CASES:
            check(explain(client, "vecs", *query), expected)

    def test_score_is_unchanged(self):
        """EXPLAINSCORE adds the explanation and leaves scores and order as
        WITHSCORES reports them."""
        client = self.server.get_new_client()
        load(client, IDX_PRODUCTS, PRODUCT_DOCS)
        # Pure-text queries are scored in the iterator and explained by the
        # predicate walk, so phrases, SLOP and weighted ORs cross both paths.
        for query in (["running"], ["r*"], ["shoes | jacket"],
                      ["running @price:[0 200]"], ['"running shoes"'],
                      ["running shoes", "SLOP", "1"],
                      ["(running|jacket)=>{$weight:2}"], ["r* shoes"]):
            plain = _decode(client.execute_command(
                "FT.SEARCH", "products", *query, "WITHSCORES", "NOCONTENT"))
            got = explain(client, "products", *query)
            assert list(got) == plain[1::2]
            assert [s for s, _ in got.values()] == [float(s) for s in plain[2::2]]
            # The tree adds up to the score it explains, including on `r*`,
            # where product:1 carries two of the expansion's words.
            for score, tree in got.values():
                assert tree[0] == (f"Final BM25 : words BM25 {score:.2f} * "
                                   "document score 1.00")

    def test_reply_shape(self):
        client = self.server.get_new_client()
        load(client, IDX_PRODUCTS, PRODUCT_DOCS)
        with pytest.raises(ResponseError,
                           match="EXPLAINSCORE must be accompanied with "
                                 "WITHSCORES"):
            client.execute_command("FT.SEARCH", "products", "running",
                                   "EXPLAINSCORE")
        expected = root("1.34", [STEM_RUNNING])

        res = _decode(client.execute_command(
            "FT.SEARCH", "products", "running", "EXPLAINSCORE", "WITHSCORES",
            "LIMIT", "0", "1", "RETURN", "1", "title"))
        assert res[0] == 2 and res[1] == "product:1"
        assert res[2][1] == expected
        assert res[3] == ["title", "red running shoes"]

        res = _decode(client.execute_command(
            "FT.SEARCH", "products", "running", "WITHSCORES", "EXPLAINSCORE",
            "SORTBY", "price", "DESC", "LIMIT", "0", "1", "NOCONTENT"))
        assert res[1] == "product:2" and res[2][1] == expected

        # Lines are simple strings: CR and LF in a tag value become spaces
        # rather than end the line.
        load(client, ["FT.CREATE", "crlf", "ON", "HASH", "PREFIX", "1", "crlf:",
                      "SCHEMA", "t", "TEXT", "tg", "TAG"],
             {"crlf:1": {"t": "x", "tg": "a\r\nb"}})
        got = explain(client, "crlf", "@tg:{a\r\nb}")
        assert got["crlf:1"][1][1][0].startswith("a  b: (")


class TestExplainScoreCluster(ValkeySearchClusterTestCase):

    def test_remote_shard_matches_single_shard(self):
        """All documents share a hash tag, so one shard holds them and its
        statistics are the standalone ones: every coordinator, local or remote
        to that shard, replies the standalone explanation."""
        cluster: ValkeyCluster = self.new_cluster_client()
        cluster.execute_command(*IDX_PRODUCTS)
        for k, v in PRODUCTS.items():
            cluster.hset(f"product:{{p}}{k}", mapping=v)
        for client in self.get_all_primary_clients():
            IndexingTestHelper.wait_for_backfill_complete_on_node(
                client, "products")
        for i in range(len(self.get_all_primary_clients())):
            client: Valkey = self.new_client_for_primary(i)
            for query, expected in PRODUCT_CASES:
                check(explain(client, "products", *query),
                      {f"product:{{p}}{k}": v for k, v in expected.items()})
