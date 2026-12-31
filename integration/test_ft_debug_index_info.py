import re

import pytest
from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker

# Distinctive user strings, so that checking for their absence means something.
TAG_SEP = "~"
LINE_RE = re.compile(rb"^db:(\d+) name:(.*?) fingerprint:\d+ version:\d+ ",
                     re.DOTALL)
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

    def test_all_dbs_and_redaction(self):
        self.create_spread([(0, "zqidxsecret"), (1, "zqidxhidden")])
        other_db = self.client_for_db(2)
        reply = index_info(other_db)
        assert reply[0] == 2
        assert sorted(db_and_name(l)[0] for l in reply[1:]) == [0, 1]
        text = b"\n".join(reply[1:])
        for secret in (b"zqidx", b"zqfld", b"zqpfx", TAG_SEP.encode()):
            assert secret not in text
        for line in reply[1:]:
            assert b"name:*redacted*" in line
            assert b"sep:*redacted*" in line
            for token in (b"db:", b"fingerprint:", b"version:"):
                assert token in line

        self.show_names()
        text = b"\n".join(index_info(other_db)[1:])
        assert b"name:zqidxsecret " in text
        assert b"name:zqidxhidden " in text
        assert f"sep:{TAG_SEP} ".encode() in text
        # Field names and prefixes are never printed.
        assert b"zqfld" not in text
        assert b"zqpfx" not in text
        assert b"*redacted*" not in text

    def test_user_indexed_memory_counts_data(self):
        create_tag_index(self.client, "zqidx", "zqpfx:", "zqfld")

        def index_user_indexed_memory():
            line = index_info(self.client)[1]
            return int(re.search(
                rb" prefixes:\d+ user_indexed_memory:(\d+) ", line).group(1))

        assert index_user_indexed_memory() == 0
        self.client.hset("zqpfx:1", "zqfld", "a")
        assert index_user_indexed_memory() > 0

    def make_sort_fixture(self):
        # Creation order differs from sorted order; uppercase and repeated
        # names across DBs check bytewise order and the DB-first key.
        names = [(1, "m"), (0, "zz"), (1, "B"), (0, "a10"), (1, "a"),
                 (0, "a2"), (0, "Zeta"), (1, "zz"), (0, "_u"), (1, "a10"),
                 (0, "b"), (1, "Q"), (0, "a"), (1, "_u")]
        self.create_spread(names)
        return sorted((db, name.encode()) for db, name in names)

    def test_sorted_and_limit(self):
        expected = self.make_sort_fixture()
        self.show_names()
        total = len(expected)
        full_sorted = index_info(self.client, "SORTED")
        assert full_sorted[0] == total
        assert [db_and_name(l) for l in full_sorted[1:]] == expected
        page = index_info(self.client, "SORTED", "LIMIT", 3, 5)
        assert page == [total] + full_sorted[4:9]
        assert index_info(self.client, "limit", 3, 5, "sorted") == page
        full = index_info(self.client)
        assert index_info(self.client, "LIMIT", 3, 5) == [total] + full[4:9]
        assert index_info(self.client, "LIMIT", 0, 0) == [total]
        assert index_info(self.client, "LIMIT", total, 3) == [total]

    @pytest.mark.parametrize("args, error", [
        (["NOSUCH"], "^Unexpected argument `NOSUCH`$"),
        (["SORTED", "SORTED"], "^SORTED given more than once$"),
        (["LIMIT", "0", "1", "LIMIT", "0", "1"], "^LIMIT given more than once$"),
        (["LIMIT", "1"], LIMIT_ERROR),
        (["LIMIT", "-1", "1"], LIMIT_ERROR),
        (["LIMIT", "5abc", "1"], LIMIT_ERROR),
    ])
    def test_errors(self, args, error):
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
