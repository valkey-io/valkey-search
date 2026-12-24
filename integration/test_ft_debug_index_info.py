import re

import pytest
from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from indexes import float_to_bytes

# Distinctive user strings, so that checking for their absence means something.
TAG_SEP = "~"
LINE_RE = re.compile(rb"^db:(\d+) name:(.*?) fingerprint:\d+ version:\d+ ",
                     re.DOTALL)
BLOCK_RE = re.compile(rb"(VECTOR|TEXT|TAG|NUMERIC)\[([^\]]*)\]")
LIMIT_ERROR = "^LIMIT requires non-negative integer offset and count$"


def index_info(client: Valkey, *args):
    return client.execute_command("FT._DEBUG", "INDEX_INFO", *args)


def create_tag_index(client: Valkey, name: str, prefix: str, field: str):
    client.execute_command(
        "FT.CREATE", name, "ON", "HASH", "PREFIX", "1", prefix,
        "SCHEMA", field, "TAG", "SEPARATOR", TAG_SEP)


def db_and_name(line: bytes):
    m = LINE_RE.match(line)
    assert m, line
    return int(m.group(1)), m.group(2)


def blocks(line: bytes):
    return [(kind, dict(tok.split(b":", 1) for tok in body.split()
                        if b":" in tok))
            for kind, body in BLOCK_RE.findall(line)]


class TestFTDebugIndexInfo(ValkeySearchTestCaseDebugMode):

    def client_for_db(self, db: int) -> Valkey:
        client: Valkey = self.server.get_new_client()
        client.select(db)
        return client

    def create_spread(self, names_by_db):
        """Creates one TAG index per name, in the given order."""
        for db, name in names_by_db:
            create_tag_index(self.client_for_db(db), name,
                             f"zqpfx{db}{name}:", f"zqfld{db}{name}")

    def show_names(self):
        self.client.config_set("search.hide-user-data-from-log", "no")

    def test_default_lists_all_dbs(self):
        self.create_spread([(0, "zqidxa"), (1, "zqidxb"), (1, "zqidxc")])
        for db in (0, 1, 2):
            reply = index_info(self.client_for_db(db))
            assert reply[0] == 3
            assert len(reply) == 4
            assert sorted(db_and_name(l)[0] for l in reply[1:]) == [0, 1, 1]

    def test_redaction_on_by_default(self):
        self.create_spread([(0, "zqidxsecret"), (1, "zqidxhidden")])
        reply = index_info(self.client)
        assert reply[0] == 2
        text = b"\n".join(reply[1:])
        for secret in (b"zqidx", b"zqfld", b"zqpfx", TAG_SEP.encode()):
            assert secret not in text
        for line in reply[1:]:
            assert b"name:*redacted*" in line
            assert b"sep:*redacted*" in line
            for token in (b"db:", b"fingerprint:", b"version:"):
                assert token in line

    def test_redaction_off_shows_names_and_separator(self):
        self.create_spread([(0, "zqidxsecret"), (1, "zqidxhidden")])
        self.show_names()
        reply = index_info(self.client)
        text = b"\n".join(reply[1:])
        assert b"name:zqidxsecret " in text
        assert b"name:zqidxhidden " in text
        assert f"sep:{TAG_SEP} ".encode() in text
        # Field names and prefixes are never printed.
        assert b"zqfld" not in text
        assert b"zqpfx" not in text
        assert b"*redacted*" not in text

    def test_field_blocks_and_memory(self):
        self.client.execute_command(
            "FT.CREATE", "zqidxmix", "ON", "HASH",
            "PREFIX", "1", "zqpfxmix:", "SCHEMA",
            "zqfhnsw", "VECTOR", "HNSW", "12", "TYPE", "FLOAT32", "DIM", "3",
            "DISTANCE_METRIC", "COSINE", "M", "24", "EF_CONSTRUCTION", "150",
            "EF_RUNTIME", "17",
            "zqfflat", "VECTOR", "FLAT", "8", "TYPE", "FLOAT32", "DIM", "5",
            "DISTANCE_METRIC", "IP", "BLOCK_SIZE", "512",
            "zqftext", "TEXT", "NOSTEM", "WITHSUFFIXTRIE",
            "zqftag", "TAG", "SEPARATOR", TAG_SEP, "CASESENSITIVE",
            "zqfnum", "NUMERIC")
        for i in range(20):
            self.client.hset(f"zqpfxmix:{i}", mapping={
                "zqfhnsw": float_to_bytes([1.0, float(i), 2.0]),
                "zqfflat": float_to_bytes([float(i)] * 5),
                "zqftext": f"word{i} other",
                "zqftag": f"a{i}{TAG_SEP}b",
                "zqfnum": str(i),
            })
        self.show_names()
        reply = index_info(self.client)
        assert reply[0] == 1 and len(reply) == 2
        line = reply[1]
        assert b" type:HASH prefixes:1 " in line

        found = blocks(line)
        # Alias order: zqfflat, zqfhnsw, zqfnum, zqftag, zqftext.
        assert [k for k, _ in found] == [
            b"VECTOR", b"VECTOR", b"NUMERIC", b"TAG", b"TEXT"]
        by_kind = {}
        for kind, params in found:
            by_kind.setdefault(kind, []).append(params)

        vectors = by_kind[b"VECTOR"]
        flat, hnsw = vectors
        assert hnsw[b"m"] == b"24"
        assert hnsw[b"efc"] == b"150"
        assert hnsw[b"efr"] == b"17"
        assert hnsw[b"dim"] == b"3"
        assert hnsw[b"metric"] == b"COSINE"
        assert flat[b"blocksize"] == b"512"
        assert flat[b"dim"] == b"5"
        assert flat[b"metric"] == b"IP"
        (text,) = by_kind[b"TEXT"]
        assert text[b"stem"] == b"false"
        assert text[b"suffixtrie"] == b"true"
        assert text[b"weight"] == b"1"
        (tag,) = by_kind[b"TAG"]
        assert tag[b"sep"] == TAG_SEP.encode()
        assert tag[b"casesens"] == b"true"

        index_mem = int(re.search(rb" prefixes:\d+ mem:(\d+) ", line).group(1))
        field_mems = [int(params[b"mem"]) for _, params in found]
        assert index_mem == sum(field_mems)
        assert index_mem > 0

    def make_sort_fixture(self):
        # Creation order differs from sorted order; uppercase and repeated
        # names across DBs check bytewise order and the DB-first key.
        names = [(1, "m"), (0, "zz"), (1, "B"), (0, "a10"), (1, "a"),
                 (0, "a2"), (0, "Zeta"), (1, "zz"), (0, "_u"), (1, "a10"),
                 (0, "b"), (1, "Q"), (0, "a"), (1, "_u")]
        self.create_spread(names)
        return sorted((db, name.encode()) for db, name in names)

    def test_sorted_order(self):
        expected = self.make_sort_fixture()
        self.show_names()
        reply = index_info(self.client, "SORTED")
        assert reply[0] == len(expected)
        assert [db_and_name(l) for l in reply[1:]] == expected
        assert index_info(self.client, "SORTED") == reply

    def test_sorted_limit_pages(self):
        expected = self.make_sort_fixture()
        self.show_names()
        full = index_info(self.client, "SORTED")
        total = len(expected)
        pages = []
        for offset in range(0, total, 4):
            page = index_info(self.client, "SORTED", "LIMIT", offset, 4)
            assert page[0] == total
            assert len(page) - 1 == min(4, total - offset)
            pages += page[1:]
        assert pages == full[1:]
        assert index_info(self.client, "SORTED", "LIMIT", 0, 0) == [total]
        assert index_info(self.client, "SORTED", "LIMIT", total, 3) == [total]
        assert index_info(self.client, "SORTED", "LIMIT", total + 5, 3) == [total]

    def test_unsorted_limit(self):
        self.create_spread([(i % 2, f"zqidx{i}") for i in range(10)])
        self.show_names()
        full = index_info(self.client)
        assert full[0] == 10
        page = index_info(self.client, "LIMIT", 2, 4)
        assert page[0] == 10
        assert page[1:] == full[3:7]
        assert index_info(self.client, "LIMIT", 0, 0) == [10]
        assert index_info(self.client, "LIMIT", 10, 1) == [10]

    def test_keywords_case_and_order(self):
        self.make_sort_fixture()
        self.show_names()
        expected = index_info(self.client, "SORTED", "LIMIT", 3, 5)
        assert len(expected) == 6
        assert index_info(self.client, "sorted", "limit", 3, 5) == expected
        assert index_info(self.client, "LIMIT", 3, 5, "SORTED") == expected
        assert index_info(self.client, "Limit", 3, 5, "sOrTeD") == expected
        assert index_info(self.client, "sorted") == index_info(
            self.client, "SORTED")

    @pytest.mark.parametrize("args, error", [
        (["NOSUCH"], "^Unexpected argument `NOSUCH`$"),
        (["SORTED", "SORTED"], "^SORTED given more than once$"),
        (["SORTED", "sorted"], "^SORTED given more than once$"),
        (["LIMIT", "0", "1", "LIMIT", "0", "1"], "^LIMIT given more than once$"),
        (["LIMIT"], LIMIT_ERROR),
        (["LIMIT", "1"], LIMIT_ERROR),
        (["SORTED", "LIMIT", "1"], LIMIT_ERROR),
        (["LIMIT", "a", "1"], LIMIT_ERROR),
        (["LIMIT", "0", "b"], LIMIT_ERROR),
        (["LIMIT", "-1", "1"], LIMIT_ERROR),
        (["LIMIT", "0", "-1"], LIMIT_ERROR),
        (["LIMIT", "5abc", "1"], LIMIT_ERROR),
    ])
    def test_errors(self, args, error):
        create_tag_index(self.client, "zqidx", "zqpfx:", "zqfld")
        with pytest.raises(ResponseError, match=error):
            index_info(self.client, *args)
        assert self.client.ping()

    def test_name_with_crlf(self):
        name = b"zq\r\nidx"
        self.client.execute_command(
            "FT.CREATE", name, "ON", "HASH", "SCHEMA", "zqfld", "NUMERIC")
        self.show_names()
        reply = index_info(self.client)
        assert reply[0] == 1
        assert db_and_name(reply[1]) == (0, name)
        assert self.client.ping()

    def test_no_indexes(self):
        assert index_info(self.client) == [0]
        assert index_info(self.client, "SORTED", "LIMIT", 0, 10) == [0]
