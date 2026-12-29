"""Integration tests for the FT.ALIAS* commands."""

import socket

import pytest
from valkey import ResponseError
from valkey.client import Valkey
from ft_info_parser import FTInfoParser
from valkey_search_test_case import ValkeySearchTestCaseBase
from valkeytestframework.conftest import resource_port_tracker

# A simple tag index used across tests.
INDEX_NAME = "alias_test_idx"
INDEX_NAME_2 = "alias_test_idx2"
ALIAS_NAME = "my_alias"

CREATE_TAG_INDEX = [
    "FT.CREATE", INDEX_NAME,
    "ON", "HASH",
    "PREFIX", "1", "doc:",
    "SCHEMA", "category", "TAG",
]

CREATE_TAG_INDEX_2 = [
    "FT.CREATE", INDEX_NAME_2,
    "ON", "HASH",
    "PREFIX", "1", "doc2:",
    "SCHEMA", "category", "TAG",
]


class TestFTAliasBasic(ValkeySearchTestCaseBase):
    """Smoke tests; detailed cases are in compatibility/generate_alias.py."""

    def test_aliasadd_and_resolve(self):
        """ALIASADD returns OK and FT.INFO resolves through the alias."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        info = list(client.execute_command("FT.INFO", ALIAS_NAME))
        idx = next((i for i, v in enumerate(info) if v == b"index_name"), None)
        assert idx is not None
        assert info[idx + 1] == INDEX_NAME.encode()

    def test_aliasdel_removes_alias(self):
        """ALIASDEL makes the alias unresolvable; index still accessible."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASDEL", ALIAS_NAME) == b"OK"
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", ALIAS_NAME)
        assert client.execute_command("FT.INFO", INDEX_NAME) is not None


class TestFTAliasDropIndex(ValkeySearchTestCaseBase):
    """Tests for FT.DROPINDEX interactions with aliases (edge cases not in compatibility)."""

    def test_dropindex_via_alias_name(self):
        """FT.DROPINDEX called with an alias name drops the real index and its
        aliases only."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASADD", "alias_idx2", INDEX_NAME_2) == b"OK"

        assert client.execute_command("FT.DROPINDEX", ALIAS_NAME) == b"OK"

        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", INDEX_NAME)
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", ALIAS_NAME)
        assert client.execute_command("FT.INFO", "alias_idx2") is not None


class TestFTAliasFlushDB(ValkeySearchTestCaseBase):
    """FLUSHDB without the coordinator removes indexes and their aliases."""

    def test_flushdb_removes_alias_for_dropped_index(self):
        """After FLUSHDB, an alias pointing to a dropped index is no longer resolvable."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        client.execute_command("FLUSHDB")

        # Index is gone.
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", INDEX_NAME)
        with pytest.raises(ResponseError, match="not found"):
            client.execute_command("FT.ALIASLIST", INDEX_NAME)
        # Alias is also gone (its target was dropped).
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", ALIAS_NAME)
        # Removed, not hidden: recreating the index does not bring it back.
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", ALIAS_NAME)
        assert client.execute_command("FT.ALIASLIST", INDEX_NAME) == []


def _get_aliases_from_info(client, name):
    """Extract the aliases list from FT.INFO response for the given name."""
    info = client.execute_command("FT.INFO", name)
    return FTInfoParser(info).aliases


class TestFTInfoAliases(ValkeySearchTestCaseBase):
    """Tests that FT.INFO reports aliases in the response."""

    def test_info_aliases_preserves_null_byte(self):
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        null_alias = b"alias_with\x00null_byte"
        assert client.execute_command("FT.ALIASADD", null_alias, INDEX_NAME) == b"OK"

        info = list(client.execute_command("FT.INFO", INDEX_NAME))
        idx = next((i for i, v in enumerate(info) if v == b"aliases"), None)
        assert idx is not None
        aliases = list(info[idx + 1])
        assert null_alias in aliases

    def test_info_multiple_aliases_sorted(self):
        """FT.INFO reports no aliases, then multiple aliases in sorted order."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert _get_aliases_from_info(client, INDEX_NAME) == []
        assert client.execute_command("FT.ALIASADD", "z_alias", INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASADD", "a_alias", INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASADD", "2024", INDEX_NAME) == b"OK"
        aliases = _get_aliases_from_info(client, INDEX_NAME)
        assert aliases == ["2024", "a_alias", "z_alias"]

    def test_info_alias_updated_after_aliasupdate(self):
        """FT.INFO follows ALIASUPDATE moving an alias and ALIASDEL removing it."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2) == b"OK"
        info = list(client.execute_command("FT.INFO", ALIAS_NAME))
        assert info[info.index(b"index_name") + 1] == INDEX_NAME_2.encode()
        assert _get_aliases_from_info(client, INDEX_NAME) == []
        assert _get_aliases_from_info(client, INDEX_NAME_2) == [ALIAS_NAME]
        assert client.execute_command("FT.ALIASDEL", ALIAS_NAME) == b"OK"
        assert _get_aliases_from_info(client, INDEX_NAME_2) == []

class TestFTAliasSwapDB(ValkeySearchTestCaseBase):
    """Tests that SWAPDB moves aliases in lockstep with their indexes."""

    def test_swapdb_exchanges_aliases_between_dbs(self):
        """SWAPDB 0 1 swaps aliases from both databases."""
        client = self.client
        alias_a = "alias_in_db0"
        alias_b = "alias_in_db1"

        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", alias_a, INDEX_NAME) == b"OK"

        client.execute_command("SELECT", "1")
        try:
            assert client.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
            assert client.execute_command("FT.ALIASADD", alias_b, INDEX_NAME_2) == b"OK"
        finally:
            client.execute_command("SELECT", "0")

        client.execute_command("SWAPDB", "0", "1")

        assert client.execute_command("FT.INFO", alias_b) is not None
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", alias_a)
        assert client.execute_command("FT.ALIASLIST", INDEX_NAME_2) == [alias_b.encode()]
        with pytest.raises(ResponseError, match="not found"):
            client.execute_command("FT.ALIASLIST", INDEX_NAME)

        client.execute_command("SELECT", "1")
        try:
            assert client.execute_command("FT.INFO", alias_a) is not None
            with pytest.raises(ResponseError):
                client.execute_command("FT.INFO", alias_b)
            assert client.execute_command("FT.ALIASLIST", INDEX_NAME) == [alias_a.encode()]
        finally:
            client.execute_command("SELECT", "0")

import os
from valkey_search_test_case import ValkeySearchTestCaseDebugMode
from util import waiters
from utils import IndexingTestHelper

def _restart_and_wait(test_case, index_name):
    """Save, restart the server, and wait until the index is ready."""
    test_case.client.execute_command("save")
    old_skiplogclean = os.environ.get("SKIPLOGCLEAN")
    try:
        os.environ["SKIPLOGCLEAN"] = "1"
        test_case.server.restart(remove_rdb=False)
        test_case.client.ping()
        # Wait until the index has finished loading/backfilling before querying.
        waiters.wait_for_true(
            lambda: IndexingTestHelper.is_indexing_complete_on_node(
                test_case.client, index_name),
            timeout=30,
        )
    finally:
        if old_skiplogclean is None:
            os.environ.pop("SKIPLOGCLEAN", None)
        else:
            os.environ["SKIPLOGCLEAN"] = old_skiplogclean


class TestFTAliasRDBPersistence(ValkeySearchTestCaseDebugMode):
    """Tests that aliases survive a SAVE + server restart cycle."""

    def test_aliases_survive_save_restore(self):
        """Live aliases resolve and search after restart, a deleted alias stays
        gone, and FT.ALIASLIST shows only the live ones."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        client.execute_command("HSET", "doc:1", "category", "books")
        for alias in ("alias_x", "alias_y", "temp_alias"):
            assert client.execute_command("FT.ALIASADD", alias, INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASDEL", "temp_alias") == b"OK"

        _restart_and_wait(self, INDEX_NAME)

        for alias in ("alias_x", "alias_y"):
            result = client.execute_command("FT.SEARCH", alias, "@category:{books}")
            assert result[0] == 1
        with pytest.raises(ResponseError):
            client.execute_command("FT.INFO", "temp_alias")
        result = client.execute_command("FT.ALIASLIST", INDEX_NAME)
        assert sorted(result) == [b"alias_x", b"alias_y"]

class TestFTAliasNameCollision(ValkeySearchTestCaseBase):
    """Tests behaviour when an alias name matches an existing index name."""

    @pytest.mark.parametrize("cmd", ["FT.ALIASADD", "FT.ALIASUPDATE"])
    def test_aliasadd_name_same_as_existing_index_allowed(self, cmd):
        """
        ALIASADD and ALIASUPDATE allow an alias whose name matches an existing
        real index. The real index takes precedence during name resolution.
        """
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        assert client.execute_command(cmd, INDEX_NAME, INDEX_NAME_2) == b"OK"
        # Real index still resolves directly via its own name.
        info = list(client.execute_command("FT.INFO", INDEX_NAME))
        idx = next((i for i, v in enumerate(info) if v == b"index_name"), None)
        assert idx is not None
        assert info[idx + 1] == INDEX_NAME.encode()
        # The shadowed alias is not listed until the index is dropped.
        assert not client.execute_command("FT.ALIASLIST", INDEX_NAME_2)
        assert client.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"
        assert list(client.execute_command("FT.ALIASLIST", INDEX_NAME_2)) == [
            INDEX_NAME.encode()]

class TestFTAliasDelEdgeCases(ValkeySearchTestCaseBase):
    """Edge cases for FT.ALIASDEL."""

    def test_aliasdel_on_index_name_returns_error(self):
        """FT.ALIASDEL called with a real index name (not an alias) returns an error."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        with pytest.raises(ResponseError) as exc_info:
            client.execute_command("FT.ALIASDEL", INDEX_NAME)
        assert "Alias does not exist" in str(exc_info.value)

    def test_aliasdel_after_drop_index_returns_error(self):
        """FT.ALIASDEL on an alias whose index was already dropped returns an error."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        # Drop the index — this should also purge the alias.
        assert client.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"
        # Now trying to delete the (already-purged) alias must fail.
        with pytest.raises(ResponseError) as exc_info:
            client.execute_command("FT.ALIASDEL", ALIAS_NAME)
        assert "Alias does not exist" in str(exc_info.value)

class TestFTListDoesNotExposeAliases(ValkeySearchTestCaseBase):
    """FT._LIST must return only real index names, never alias names."""

    def test_alias_not_in_ft_list(self):
        """FT._LIST does not include alias names."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        listed = client.execute_command("FT._LIST")
        assert INDEX_NAME.encode() in listed
        assert ALIAS_NAME.encode() not in listed

class TestFTAliasNameBoundaries(ValkeySearchTestCaseBase):
    """Boundary tests for alias name values."""

    @pytest.mark.parametrize("args", [
        ["FT.ALIASADD", "", INDEX_NAME],
        ["FT.ALIASUPDATE", "", INDEX_NAME],
        ["FT.ALIASDEL", ""],
    ])
    def test_empty_alias_name_rejected(self, args):
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        with pytest.raises(ResponseError, match="Alias name cannot be empty"):
            client.execute_command(*args)

    @pytest.mark.parametrize("cmd", ["FT.ALIASADD", "FT.ALIASUPDATE"])
    def test_empty_index_name_rejected(self, cmd):
        with pytest.raises(ResponseError, match="Index name cannot be empty"):
            self.client.execute_command(cmd, ALIAS_NAME, "")


class TestFTAliasList(ValkeySearchTestCaseBase):
    """Tests for FT.ALIASLIST edge cases not covered by compatibility tests."""

    def test_aliaslist_resp3_set(self):
        """FT.ALIASLIST replies with a set under RESP3."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", "alias_a", INDEX_NAME) == b"OK"
        assert client.execute_command("FT.ALIASADD", "alias_b", INDEX_NAME) == b"OK"
        # valkey-py parses a RESP3 set into a list, so check the wire bytes.
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=10) as sock:
            sock.sendall(b"HELLO 3\r\nFT.ALIASLIST " + INDEX_NAME.encode() + b"\r\n")
            buf = b""
            # "~2" header plus two bulk strings is five CRLF-terminated lines.
            while b"~2\r\n" not in buf or buf[buf.index(b"~2\r\n"):].count(b"\r\n") < 5:
                chunk = sock.recv(4096)
                assert chunk
                buf += chunk
        reply = buf[buf.index(b"~2\r\n"):].split(b"\r\n")
        assert reply[0] == b"~2"
        assert {reply[2], reply[4]} == {b"alias_a", b"alias_b"}

    def test_aliaslist_wrong_arity(self):
        """FT.ALIASLIST takes exactly one argument."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        for args in [[], [INDEX_NAME, "extra"]]:
            with pytest.raises(ResponseError, match="wrong number of arguments"):
                client.execute_command("FT.ALIASLIST", *args)

    def test_aliaslist_per_db_isolation(self):
        """Aliases are per database: one name can point at a different index in
        each, and FLUSHDB of one database leaves the other's aliases."""
        client = self.client
        assert client.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        client.execute_command("SELECT", "1")
        try:
            with pytest.raises(ResponseError):
                client.execute_command("FT.INFO", ALIAS_NAME)
            assert client.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
            assert client.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME_2) == b"OK"
            assert client.execute_command("FT.ALIASLIST", INDEX_NAME_2) == [ALIAS_NAME.encode()]
            with pytest.raises(ResponseError, match="not found"):
                client.execute_command("FT.ALIASLIST", INDEX_NAME)
        finally:
            client.execute_command("SELECT", "0")

        assert client.execute_command("FT.ALIASLIST", INDEX_NAME) == [ALIAS_NAME.encode()]
        client.execute_command("FLUSHDB")

        client.execute_command("SELECT", "1")
        try:
            info = list(client.execute_command("FT.INFO", ALIAS_NAME))
            assert info[info.index(b"index_name") + 1] == INDEX_NAME_2.encode()
        finally:
            client.execute_command("SELECT", "0")


class TestFTAliasAclPrefixCheck(ValkeySearchTestCaseBase):
    """ALIASADD/ALIASUPDATE/ALIASDEL must enforce the same key-prefix ACL
    check as FT.CREATE/FT.DROPINDEX/FT.INFO."""

    def _restricted_client(self, prefix):
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "ACL", "SETUSER", "alias_acl_user", "on", ">alias_acl_pass",
            f"~{prefix}*", "&*", "-@all", "+@all",
        )
        client.execute_command("AUTH", "alias_acl_user", "alias_acl_pass")
        return client

    @pytest.mark.parametrize("cmd", ["FT.ALIASADD", "FT.ALIASUPDATE"])
    def test_rejected_for_wrong_prefix(self, cmd):
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_b:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        with pytest.raises(ResponseError, match="(?i)permission"):
            restricted.execute_command(cmd, ALIAS_NAME, INDEX_NAME)

    def test_aliasdel_rejected_for_wrong_prefix(self):
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_b:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        assert admin.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        with pytest.raises(ResponseError, match="(?i)permission"):
            restricted.execute_command("FT.ALIASDEL", ALIAS_NAME)

    def test_aliaslist_requires_read_access_to_index_prefixes(self):
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_b:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        assert admin.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        with pytest.raises(ResponseError, match="(?i)permission"):
            restricted.execute_command("FT.ALIASLIST", INDEX_NAME)

        restricted = self._restricted_client("prefix_b:")
        assert restricted.execute_command("FT.ALIASLIST", INDEX_NAME) == [
            ALIAS_NAME.encode()
        ]

    def test_aliasadd_allowed_for_matching_prefix(self):
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_a:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        assert restricted.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

    def test_aliasupdate_rejected_when_repointing_away_from_forbidden_owner(self):
        """A user restricted to the new index's prefix cannot repoint an
        alias away from an index outside that prefix, even though they can
        write the target."""
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_b:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME_2, "ON", "HASH",
            "PREFIX", "1", "prefix_a:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        assert admin.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        with pytest.raises(ResponseError, match="(?i)permission"):
            restricted.execute_command("FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2)

    def test_aliasdel_checks_alias_owner_not_shadowing_index(self):
        """ALIASDEL on an alias must check the alias's own owner, not a real
        index that happens to share the alias's name (shadowing)."""
        admin = self.client
        assert admin.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_b:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        assert admin.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        # A real index shadowing the alias's name, restricted to prefix_a.
        assert admin.execute_command(
            "FT.CREATE", ALIAS_NAME, "ON", "HASH",
            "PREFIX", "1", "prefix_a:",
            "SCHEMA", "category", "TAG",
        ) == b"OK"

        restricted = self._restricted_client("prefix_a:")
        with pytest.raises(ResponseError, match="(?i)permission"):
            restricted.execute_command("FT.ALIASDEL", ALIAS_NAME)
