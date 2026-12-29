"""Cluster tests for the FT.ALIAS* commands."""

import os
import re
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

import pytest
from valkey import ResponseError
from valkey_search_test_case import ValkeySearchClusterTestCase, ValkeySearchClusterTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util import waiters
from utils import IndexingTestHelper
from ft_info_parser import FTInfoParser

INDEX_NAME = "alias_cluster_idx"
INDEX_NAME_2 = "alias_cluster_idx2"
ALIAS_NAME = "cluster_alias"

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


def _wait_for_alias_on_all_nodes(nodes, alias_name, expect_present=True):
    """
    Poll until alias_name is (or is not) resolvable via FT.INFO on every node.
    """
    def check():
        for node in nodes:
            try:
                node.execute_command("FT.INFO", alias_name)
                if not expect_present:
                    return False
            except ResponseError:
                if expect_present:
                    return False
        return True

    waiters.wait_for_true(check)


def _flat_all_aliases(node):
    """Every alias on `node` as a flat [alias, index, ...] list sorted by alias."""
    pairs = []
    for index in node.execute_command("FT._LIST"):
        pairs += [(alias, index)
                  for alias in node.execute_command("FT.ALIASLIST", index)]
    return [name for pair in sorted(pairs) for name in pair]


def _wait_for_all_aliases_on_all_nodes(nodes, expected):
    """Poll until the aliases of all indexes equal `expected` on every node.

    `expected` is a flat [alias, index, ...] list sorted by alias.
    """
    def check():
        try:
            return all(_flat_all_aliases(node) == expected for node in nodes)
        except ResponseError as e:
            # An index was dropped between FT._LIST and FT.ALIASLIST.
            if "not found" not in str(e):
                raise
            return False
    waiters.wait_for_true(check)


def _parse_text_proto(text):
    """Nested dict of lists from a protobuf DebugString."""
    tokens = re.findall(r'"(?:[^"\\]|\\.)*"|[{}]|[^\s{}]+', text)

    def parse(i):
        message = {}
        while i < len(tokens) and tokens[i] != "}":
            name = tokens[i].rstrip(":")
            if tokens[i + 1] == "{":
                value, i = parse(i + 2)
                i += 1
            else:
                value, i = tokens[i + 1].strip('"'), i + 2
            message.setdefault(name, []).append(value)
        return message, i

    return parse(0)[0]


def metadata_state(node):
    """(top_level_version, {(type, id): (version, fingerprint)}) of the
    node's coordinator metadata."""
    metadata = _parse_text_proto(node.execute_command(
        "FT._DEBUG", "SHOW_METADATA").decode(errors="replace"))
    header = metadata.get("version_header", [{}])[0]
    entries = {}
    for namespace in metadata.get("type_namespace_map", []):
        type_name = namespace["key"][0]
        for entry in namespace["value"][0].get("entries", []):
            value = entry["value"][0]
            entries[(type_name, entry["key"][0])] = (
                int(value.get("version", ["0"])[0]),
                int(value.get("fingerprint", ["0"])[0]))
    return int(header.get("top_level_version", ["0"])[0]), entries


def metadata_header(node):
    """(top_level_version, top_level_fingerprint) of the node's metadata."""
    header = _parse_text_proto(node.execute_command(
        "FT._DEBUG", "SHOW_METADATA").decode(errors="replace")).get(
            "version_header", [{}])[0]
    return (int(header.get("top_level_version", ["0"])[0]),
            int(header.get("top_level_fingerprint", ["0"])[0]))


def settle_metadata(primaries):
    """Broadcast from every primary until all hold the same metadata, rather
    than wait for the periodic broadcast (30s +/- 50%)."""
    def converged():
        for node in primaries:
            node.execute_command("FT._DEBUG", "BROADCAST_METADATA")
        return len({metadata_header(node) for node in primaries}) == 1
    waiters.wait_for_true(converged)


def reply_text(reply):
    """b"OK" as "OK", an error as its message without the ERR prefix."""
    if isinstance(reply, Exception):
        text = str(reply)
        return text[4:] if text.startswith("ERR ") else text
    return reply.decode() if isinstance(reply, bytes) else reply


def _add_aliases_raising_version(node, index_name, count):
    """Add `count` padding aliases to index_name, raising its metadata version."""
    for i in range(count):
        assert node.execute_command(
            "FT.ALIASADD", f"pad{i}", index_name) == b"OK"


class TestFTAliasClusterPropagation(ValkeySearchClusterTestCase):
    """
    Verify that alias mutations on one primary propagate to all cluster nodes.
    """

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def _verify_alias_on_all_nodes(self, alias_name, expected_index):
        """Assert the alias resolves to expected_index on every primary."""
        for node in self._all_primaries():
            info = list(node.execute_command("FT.INFO", alias_name))
            idx = next(
                (i for i, v in enumerate(info) if v == b"index_name"),
                None,
            )
            assert idx is not None, "FT.INFO missing index_name field"
            assert info[idx + 1] == expected_index.encode(), (
                f"Expected alias to resolve to {expected_index}, "
                f"got {info[idx + 1]}"
            )

    def _verify_alias_absent_on_all_nodes(self, alias_name):
        """Assert the alias is not resolvable on any primary."""
        for node in self._all_primaries():
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", alias_name)

    # ------------------------------------------------------------------
    # ALIASADD propagation
    # ------------------------------------------------------------------

    def test_aliasadd_propagates_to_all_nodes(self):
        """ALIASADD on node 1, not the node that created the index, must be
        visible via FT.INFO on every node."""
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node1.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

        # Command waited for consistency — alias is visible immediately.
        self._verify_alias_on_all_nodes(ALIAS_NAME, INDEX_NAME)

    def test_aliasadd_duplicate_rejected_cluster_wide(self):
        """A duplicate ALIASADD is rejected even after the first has propagated."""
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)

        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

        # Second add pointing to a different index must fail.
        with pytest.raises(ResponseError) as exc_info:
            node1.execute_command("FT.ALIASADD", ALIAS_NAME, INDEX_NAME_2)
        assert "Alias already exists" in str(exc_info.value)

    # ------------------------------------------------------------------
    # ALIASDEL propagation
    # ------------------------------------------------------------------

    def test_aliasdel_propagates_to_all_nodes(self):
        """ALIASDEL on node 1 must remove an alias added on node 0 from
        every node."""
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)

        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

        assert node1.execute_command("FT.ALIASDEL", ALIAS_NAME) == b"OK"

        # Command waited for consistency — alias is gone immediately.
        self._verify_alias_absent_on_all_nodes(ALIAS_NAME)

    # ------------------------------------------------------------------
    # ALIASUPDATE propagation
    # ------------------------------------------------------------------

    def test_aliasupdate_back_and_forth_follows_last_target(self):
        """Repeated FT.ALIASUPDATE leaves the alias on the last target on
        every node, regardless of which index has the higher version; the
        last move is to the lower-version index."""
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        _add_aliases_raising_version(node0, INDEX_NAME_2, 3)
        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        for node, target in ((node1, INDEX_NAME_2), (node0, INDEX_NAME),
                             (node1, INDEX_NAME_2), (node0, INDEX_NAME)):
            assert node.execute_command(
                "FT.ALIASUPDATE", ALIAS_NAME, target) == b"OK"

        _wait_for_all_aliases_on_all_nodes(
            self._all_primaries(),
            [ALIAS_NAME.encode(), INDEX_NAME.encode(),
             b"pad0", INDEX_NAME_2.encode(),
             b"pad1", INDEX_NAME_2.encode(),
             b"pad2", INDEX_NAME_2.encode()])
        self._verify_alias_on_all_nodes(ALIAS_NAME, INDEX_NAME)

    def test_aliasupdate_on_non_zero_node_propagates(self):
        """ALIASUPDATE issued on node 1 propagates the new target to all nodes."""
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)

        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"
        self._verify_alias_on_all_nodes(ALIAS_NAME, INDEX_NAME)

        # Issue ALIASUPDATE from node 1.
        assert node1.execute_command(
            "FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2
        ) == b"OK"
        self._verify_alias_on_all_nodes(ALIAS_NAME, INDEX_NAME_2)

    # ------------------------------------------------------------------
    # DROPINDEX makes aliases unresolvable
    # ------------------------------------------------------------------

    def test_dropindex_tombstones_alias_on_all_nodes(self):
        """DROPINDEX makes every alias of the index unresolvable on every
        node."""
        node0 = self.new_client_for_primary(0)

        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        for alias in ("alias_a", "alias_b"):
            assert node0.execute_command(
                "FT.ALIASADD", alias, INDEX_NAME) == b"OK"

        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"

        # DROPINDEX waits for index consistency, not alias cleanup — poll.
        for alias in ("alias_a", "alias_b"):
            _wait_for_alias_on_all_nodes(
                self._all_primaries(), alias, expect_present=False)


class TestFTAliasDropIndexCluster(ValkeySearchClusterTestCase):
    """Cluster tests for FT.DROPINDEX interactions with aliases."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def test_dropindex_via_alias_name_cluster(self):
        """FT.DROPINDEX called with an alias name drops the real index cluster-wide."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

        # Drop using the alias name.
        assert node0.execute_command("FT.DROPINDEX", ALIAS_NAME) == b"OK"

        # Both the index and alias should be gone on all nodes.
        _wait_for_alias_on_all_nodes(
            self._all_primaries(), ALIAS_NAME, expect_present=False
        )
        for node in self._all_primaries():
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", INDEX_NAME)

    def test_alias_readd_after_drop_and_recreate_cluster(self):
        """After drop+recreate, an alias can be re-added in cluster mode."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"
        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"

        _wait_for_alias_on_all_nodes(
            self._all_primaries(), ALIAS_NAME, expect_present=False
        )

        # Recreate and re-add alias.
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"

        _wait_for_alias_on_all_nodes(
            self._all_primaries(), ALIAS_NAME, expect_present=True
        )


class TestFTAliasDelEdgeCasesCluster(ValkeySearchClusterTestCase):
    """Cluster edge-case tests for FT.ALIASDEL."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def test_aliasdel_after_drop_index_deletes_dead_alias_cluster(self):
        """FT.ALIASDEL on an alias whose index was dropped deletes it."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"
        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"

        _wait_for_alias_on_all_nodes(
            self._all_primaries(), ALIAS_NAME, expect_present=False
        )
        # No command lists the dead alias, but the metadata does, with
        # content (a fingerprint), until it is deleted.
        assert metadata_state(node0)[1][("vs_alias", ALIAS_NAME)][1] != 0

        # The alias is dead, not gone: deleting it succeeds once, after which
        # it does not exist.
        assert node0.execute_command("FT.ALIASDEL", ALIAS_NAME) == b"OK"
        assert metadata_state(node0)[1][("vs_alias", ALIAS_NAME)][1] == 0
        with pytest.raises(ResponseError) as exc_info:
            node0.execute_command("FT.ALIASDEL", ALIAS_NAME)
        assert "Alias does not exist" in str(exc_info.value)


    def test_aliasdel_dead_alias_checks_index_of_that_name(self):
        """A dead alias is judged dead on this node only. While an index with
        its target's name exists, deleting it, or moving it with FT.ALIASADD
        or FT.ALIASUPDATE, needs write access to that index; once no such
        index exists, it needs none."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(
            "FT.CREATE", "other_idx", "ON", "HASH", "PREFIX", "1", "other:",
            "SCHEMA", "t", "TAG") == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes("other_idx")
        assert node0.execute_command("FT.ALIASADD", "a1", INDEX_NAME) == b"OK"
        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        _wait_for_alias_on_all_nodes(
            self._all_primaries(), "a1", expect_present=False)

        node0.execute_command(
            "ACL", "SETUSER", "alias_del_user", "on", ">alias_del_pass",
            "~other:*", "&*", "+@all")
        try:
            restricted = self.new_client_for_primary(0)
            restricted.execute_command(
                "AUTH", "alias_del_user", "alias_del_pass")
            with pytest.raises(ResponseError, match="(?i)permission"):
                restricted.execute_command("FT.ALIASDEL", "a1")
            for cmd in ("FT.ALIASADD", "FT.ALIASUPDATE"):
                with pytest.raises(ResponseError, match="(?i)permission"):
                    restricted.execute_command(cmd, "a1", "other_idx")

            assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"
            assert restricted.execute_command("FT.ALIASDEL", "a1") == b"OK"
        finally:
            node0.execute_command("ACL", "DELUSER", "alias_del_user")


class TestFTAliasNameCollisionCluster(ValkeySearchClusterTestCase):
    """Cluster tests for alias name matching an existing index name."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def test_aliasdel_name_same_as_existing_index_cluster(self):
        """FT.ALIASDEL succeeds although the name still resolves to the index."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        assert node0.execute_command("FT.ALIASADD", INDEX_NAME, INDEX_NAME_2) == b"OK"

        assert node0.execute_command("FT.ALIASDEL", INDEX_NAME) == b"OK"

    def test_dropindex_name_same_as_existing_alias_cluster(self):
        """FT.DROPINDEX succeeds although the name now resolves to the alias."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        assert node0.execute_command("FT.ALIASADD", INDEX_NAME, INDEX_NAME_2) == b"OK"

        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"


class TestFTAliasListMultiIndexCluster(ValkeySearchClusterTestCase):
    """Cluster tests for FT.ALIASLIST across multiple indexes."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def test_aliaslist_dropindex_only_removes_its_aliases_cluster(self):
        """Dropping one index only removes its aliases from ALIASLIST on all nodes."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        assert node0.execute_command(
            "FT.ALIASADD", "alias_idx1", INDEX_NAME
        ) == b"OK"
        assert node0.execute_command(
            "FT.ALIASADD", "alias_idx2", INDEX_NAME_2
        ) == b"OK"

        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"

        _wait_for_alias_on_all_nodes(
            self._all_primaries(), "alias_idx1", expect_present=False
        )

        for node in self._all_primaries():
            assert node.execute_command("FT.ALIASLIST", INDEX_NAME_2) == [b"alias_idx2"]
            with pytest.raises(ResponseError, match="not found"):
                node.execute_command("FT.ALIASLIST", INDEX_NAME)


class TestFTAliasFlushAllCluster(ValkeySearchClusterTestCase):
    """In coordinator mode FLUSHALL recreates indexes at their metadata
    version, so their aliases stay live."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def test_flushall_preserves_multiple_aliases(self):
        """FLUSHALL preserves all aliases across multiple indexes."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        assert node0.execute_command(
            "FT.ALIASADD", "alias_a", INDEX_NAME
        ) == b"OK"
        assert node0.execute_command(
            "FT.ALIASADD", "alias_b", INDEX_NAME_2
        ) == b"OK"

        cluster_client = self.new_cluster_client()
        cluster_client.execute_command("FLUSHALL")

        # Aliases survive FLUSHALL in coordinator mode.
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)
        _wait_for_alias_on_all_nodes(
            self._all_primaries(), "alias_a", expect_present=True
        )
        _wait_for_alias_on_all_nodes(
            self._all_primaries(), "alias_b", expect_present=True
        )

        for node in self._all_primaries():
            assert node.execute_command("FT.ALIASLIST", INDEX_NAME) == [b"alias_a"]
            assert node.execute_command("FT.ALIASLIST", INDEX_NAME_2) == [b"alias_b"]


class TestFTAliasRDBPersistenceCluster(ValkeySearchClusterTestCaseDebugMode):
    """Tests that aliases survive save/restart in cluster mode."""

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _wait_for_index_on_all_nodes(self, index_name):
        nodes = self._all_primaries()
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, index_name
        )

    def _save_and_restart_all(self):
        """Save RDB on all nodes, then restart all of them."""
        for rg in self.replication_groups:
            rg.primary.client.execute_command("SAVE")

        os.environ["SKIPLOGCLEAN"] = "1"
        try:
            for rg in self.replication_groups:
                rg.primary.server.restart(remove_rdb=False)

            # Wait for all nodes to be reachable.
            for rg in self.replication_groups:
                waiters.wait_for_true(
                    lambda rg=rg: _node_responsive(rg.primary),
                )
        finally:
            os.environ.pop("SKIPLOGCLEAN", None)

    def test_aliasupdate_to_lower_version_index_survives_restart(self):
        """An alias moved to an index with a lower metadata version stays put
        on every node, and a deleted alias stays deleted, before and after a
        full cluster restart."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)

        _add_aliases_raising_version(node0, INDEX_NAME, 2)
        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        assert node0.execute_command(
            "FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2) == b"OK"
        assert node0.execute_command(
            "FT.ALIASADD", "deleted", INDEX_NAME) == b"OK"
        assert node0.execute_command("FT.ALIASDEL", "deleted") == b"OK"

        expected = [ALIAS_NAME.encode(), INDEX_NAME_2.encode(),
                    b"pad0", INDEX_NAME.encode(),
                    b"pad1", INDEX_NAME.encode()]
        _wait_for_all_aliases_on_all_nodes(self._all_primaries(), expected)

        self._save_and_restart_all()
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)
        _wait_for_all_aliases_on_all_nodes(self._all_primaries(), expected)
        for node in self._all_primaries():
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", "deleted")

    def test_node_restarted_from_stale_rdb_catches_up(self):
        """A node restarted from an RDB saved before the alias moved converges
        to the cluster's current target instead of its stale one."""
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert node0.execute_command(*CREATE_TAG_INDEX_2) == b"OK"
        self._wait_for_index_on_all_nodes(INDEX_NAME)
        self._wait_for_index_on_all_nodes(INDEX_NAME_2)
        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"

        rg = self.replication_groups[1]
        rg.primary.client.execute_command("SAVE")
        assert node0.execute_command(
            "FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2) == b"OK"
        os.environ["SKIPLOGCLEAN"] = "1"
        try:
            # Restart node1 from the RDB saved before the move.
            rg.primary.server.exit(False)
            rg.primary.server.start()
            waiters.wait_for_true(lambda: _node_responsive(rg.primary))
        finally:
            os.environ.pop("SKIPLOGCLEAN", None)

        _wait_for_all_aliases_on_all_nodes(
            self._all_primaries(), [ALIAS_NAME.encode(), INDEX_NAME_2.encode()])


def _node_responsive(node):
    """Return True if a node responds to PING."""
    try:
        node.client.ping()
        return True
    except Exception:
        return False


class TestFTAliasHashtagValidationCluster(ValkeySearchClusterTestCase):
    """A single-slot index only accepts aliases with its hashtag, so the
    alias routes to the same slot. The rule's cases are covered by
    HashtagAliasValidationTest; this checks it end to end in a cluster."""

    def test_alias_hashtag_must_match_single_slot_index(self):
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(
            "FT.CREATE", "idx{slot1}",
            "ON", "HASH",
            "PREFIX", "1", "doc:{slot1}",
            "SCHEMA", "category", "TAG",
        ) == b"OK"
        nodes = [self.new_client_for_primary(i)
                 for i in range(self.CLUSTER_SIZE)]
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, "idx{slot1}")

        for cmd in ("FT.ALIASADD", "FT.ALIASUPDATE"):
            for alias in ("alias{slot2}", "plain_alias"):
                with pytest.raises(ResponseError) as exc_info:
                    node0.execute_command(cmd, alias, "idx{slot1}")
                assert "hashtag does not match" in str(exc_info.value)

        assert node0.execute_command(
            "FT.ALIASADD", "alias{slot1}", "idx{slot1}") == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            nodes, [b"alias{slot1}", b"idx{slot1}"])


class TestFTAliasReplicaCluster(ValkeySearchClusterTestCase):
    """Alias changes reach replicas, and replicas reject alias writes."""

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True
    )
    def test_alias_changes_reach_replica(self):
        rg = self.get_replication_group(0)
        primary = rg.get_primary_connection()
        replica = rg.get_replica_connection(0)
        assert primary.execute_command(*CREATE_TAG_INDEX) == b"OK"
        assert primary.execute_command(*CREATE_TAG_INDEX_2) == b"OK"

        assert primary.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            [replica], [ALIAS_NAME.encode(), INDEX_NAME.encode()])

        for args in (("FT.ALIASADD", "other", INDEX_NAME),
                     ("FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2),
                     ("FT.ALIASDEL", ALIAS_NAME)):
            with pytest.raises(ResponseError) as exc_info:
                replica.execute_command(*args)
            assert "read only replica" in str(exc_info.value)

        assert primary.execute_command(
            "FT.ALIASUPDATE", ALIAS_NAME, INDEX_NAME_2) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            [replica], [ALIAS_NAME.encode(), INDEX_NAME_2.encode()])

        assert primary.execute_command("FT.ALIASDEL", ALIAS_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes([replica], [])


class TestFTInfoAliasScopeCluster(ValkeySearchClusterTestCase):

    @pytest.mark.parametrize("scope", ["PRIMARY", "CLUSTER"])
    def test_info_via_alias_reports_canonical_name(self, scope):
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        nodes = [self.new_client_for_primary(i)
                 for i in range(self.CLUSTER_SIZE)]
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            nodes, INDEX_NAME
        )

        assert node0.execute_command(
            "FT.ALIASADD", ALIAS_NAME, INDEX_NAME
        ) == b"OK"
        _wait_for_alias_on_all_nodes(nodes, ALIAS_NAME, expect_present=True)

        raw = node0.execute_command("FT.INFO", ALIAS_NAME, scope)
        info = FTInfoParser(raw)
        assert info.index_name == INDEX_NAME


class AliasDebugClusterTestCase(ValkeySearchClusterTestCaseDebugMode):

    def get_config_file_lines(self, testdir, port):
        return super().get_config_file_lines(testdir, port) + [
            "search.ft-info-timeout-ms 1000"]

    def _all_primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _create_indexes_with_docs(self, count_a=3, count_b=5):
        """INDEX_NAME holds count_a books, INDEX_NAME_2 count_b."""
        node0 = self.new_client_for_primary(0)
        cluster_client = self.new_cluster_client()
        for create in (CREATE_TAG_INDEX, CREATE_TAG_INDEX_2):
            assert node0.execute_command(*create) == b"OK"
        for i in range(count_a):
            cluster_client.execute_command("HSET", f"doc:{i}", "category", "books")
        for i in range(count_b):
            cluster_client.execute_command("HSET", f"doc2:{i}", "category", "books")
        for index in (INDEX_NAME, INDEX_NAME_2):
            IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
                self._all_primaries(), index)
        return ([f"doc:{i}".encode() for i in range(count_a)],
                [f"doc2:{i}".encode() for i in range(count_b)])


def _search_keys(node, index, *args):
    result = node.execute_command(
        "FT.SEARCH", index, "@category:{books}", "NOCONTENT",
        "LIMIT", "0", "100", *args)
    return sorted(result[1:])


def _aggregate_count(node, index):
    result = node.execute_command(
        "FT.AGGREGATE", index, "@category:{books}",
        "GROUPBY", "1", "@category", "REDUCE", "COUNT", "0", "AS", "count")
    row = result[1]
    return int(row[row.index(b"count") + 1])


class TestFTAliasResolvedNameFanout(AliasDebugClusterTestCase):
    """The coordinator sends shards the index its alias resolved to, so a
    shard that maps the alias elsewhere still searches that index."""

    def test_shards_search_the_coordinators_target(self):
        keys_a, keys_b = self._create_indexes_with_docs()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"

        node1.execute_command(
            "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
            "PauseReconcileApply", "yes")
        # node1 cannot learn the move, so node0's check times out.
        with pytest.raises(ResponseError, match="Unable to contact"):
            node0.execute_command("FT.ALIASUPDATE", "p", INDEX_NAME_2)
        assert node1.execute_command("FT.ALIASLIST", INDEX_NAME) == [b"p"]
        assert node0.execute_command("FT.ALIASLIST", INDEX_NAME_2) == [b"p"]

        assert _search_keys(node1, "p") == keys_a
        assert _search_keys(node0, "p") == keys_b
        assert _aggregate_count(node1, "p") == len(keys_a)
        assert _aggregate_count(node0, "p") == len(keys_b)

        node1.execute_command(
            "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
            "PauseReconcileApply", "no")
        settle_metadata(self._all_primaries())
        assert _search_keys(node1, "p") == keys_b


class TestFTAliasInFlightSearch(AliasDebugClusterTestCase):
    """A search through an alias that is already running on a shard is
    not disturbed by an alias change: an unrelated FT.ALIASADD leaves the
    index version alone, and moving the alias does not move the search."""

    PAUSEPOINT = "background_search_completing"

    @pytest.mark.parametrize("change", [
        ("FT.ALIASADD", "q", INDEX_NAME),
        ("FT.ALIASUPDATE", "p", INDEX_NAME_2),
    ])
    def test_in_flight_search_through_alias(self, change):
        keys_a, _ = self._create_indexes_with_docs()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"

        node1.execute_command("FT._DEBUG", "PAUSEPOINT", "SET", self.PAUSEPOINT)
        with ThreadPoolExecutor() as executor:
            search = executor.submit(
                _search_keys, self.new_client_for_primary(0), "p",
                "ALLSHARDS", "CONSISTENT")
            waiters.wait_for_true(lambda: int(node1.execute_command(
                "FT._DEBUG", "PAUSEPOINT", "TEST", self.PAUSEPOINT)) > 0)
            assert node0.execute_command(*change) == b"OK"
            node1.execute_command(
                "FT._DEBUG", "PAUSEPOINT", "RESET", self.PAUSEPOINT)
            assert search.result() == keys_a


class TestFTAliasFlushDBCoordinator(AliasDebugClusterTestCase):
    """FLUSHDB in coordinator mode recreates the indexes at their
    metadata versions, so their aliases stay live and nothing is written."""

    def test_flushdb_keeps_aliases_and_metadata(self):
        self._create_indexes_with_docs()
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
        assert node0.execute_command("FT.ALIASADD", "q", INDEX_NAME_2) == b"OK"
        expected = [b"p", INDEX_NAME.encode(), b"q", INDEX_NAME_2.encode()]
        before = [metadata_state(n) for n in self._all_primaries()]

        for node in self._all_primaries():
            node.execute_command("FLUSHDB")
        for index in (INDEX_NAME, INDEX_NAME_2):
            IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
                self._all_primaries(), index)
        _wait_for_all_aliases_on_all_nodes(self._all_primaries(), expected)
        assert [metadata_state(n) for n in self._all_primaries()] == before
        for node in self._all_primaries():
            assert FTInfoParser(
                node.execute_command("FT.INFO", "p")).index_name == INDEX_NAME


class TestFTAliasCursorCluster(AliasDebugClusterTestCase):
    """A cursor opened through an alias belongs to the index the alias
    named then. It survives FT.ALIASUPDATE and FT.ALIASDEL and is closed by
    FT.DROPINDEX even when the index is created again."""

    def _open_cursor(self):
        cluster_client = self.new_cluster_client()
        node0 = self.new_client_for_primary(0)
        for name, prefix in ((INDEX_NAME, "h:"), (INDEX_NAME_2, "h2:")):
            assert node0.execute_command(
                "FT.CREATE", name, "ON", "HASH", "PREFIX", "1", prefix,
                "SCHEMA", "price", "NUMERIC") == b"OK"
        for i in range(1, 6):
            cluster_client.execute_command("HSET", f"h:{i}", "price", i * 10)
        for index in (INDEX_NAME, INDEX_NAME_2):
            IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
                self._all_primaries(), index)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
        batch, cursor = node0.execute_command(
            "FT.AGGREGATE", "p", "@price:[-inf inf]", "LOAD", "1", "@price",
            "SORTBY", "2", "@price", "ASC", "WITHCURSOR", "COUNT", "2")
        assert [row[1] for row in batch[1:]] == [b"10", b"20"]
        return node0, cursor

    @staticmethod
    def _read(node, index, cursor):
        batch, _ = node.execute_command(
            "FT.CURSOR", "READ", index, cursor, "COUNT", "2")
        return [row[1] for row in batch[1:]]

    def test_cursor_survives_aliasupdate(self):
        node0, cursor = self._open_cursor()
        assert node0.execute_command(
            "FT.ALIASUPDATE", "p", INDEX_NAME_2) == b"OK"
        assert self._read(node0, INDEX_NAME, cursor) == [b"30", b"40"]
        # p now names the other index; the cursor still reads its own.
        assert self._read(node0, "p", cursor) == [b"50"]

    def test_cursor_survives_aliasdel(self):
        node0, cursor = self._open_cursor()
        assert node0.execute_command("FT.ALIASDEL", "p") == b"OK"
        with pytest.raises(ResponseError, match="not found"):
            self._read(node0, "p", cursor)
        assert self._read(node0, INDEX_NAME, cursor) == [b"30", b"40"]

    def test_cursor_closed_by_dropindex_and_recreate(self):
        node0, cursor = self._open_cursor()
        assert node0.execute_command("FT.DROPINDEX", INDEX_NAME) == b"OK"
        assert node0.execute_command(
            "FT.CREATE", INDEX_NAME, "ON", "HASH", "PREFIX", "1", "h:",
            "SCHEMA", "price", "NUMERIC") == b"OK"
        for name in (INDEX_NAME, "p"):
            with pytest.raises(ResponseError):
                self._read(node0, name, cursor)
        assert int(node0.info("SEARCH")["search_num_cursors"]) == 0


# ----------------------------------------------------------------------
# Version gate: FT.ALIASADD and FT.ALIASUPDATE first ask every node,
# replicas included, for its module version. A node below the alias release,
# or one that does not answer, refuses the command before anything is
# written. A writer whose copy of the target index is stale writes an alias
# every other node sees as dead.
# ----------------------------------------------------------------------

GATE_REFUSAL = ("FT.ALIASADD and FT.ALIASUPDATE require every node in the "
                "cluster to run search module 1.4.0 or later")
TIMEOUT_ERR = "Unable to contact all cluster members"
WRITES_PAUSED = "Writes are paused; retry"
# ValkeyVersion(1, 3, 0).ToInt()
RELEASE_1_3_0 = (1 << 16) | (3 << 8)


def _stalls(executor, client, seconds=0.3):
    """True when the node behind `client` does not answer a PING in time."""
    try:
        executor.submit(client.ping).result(timeout=seconds)
        return False
    except FutureTimeout:
        return True


def _execute(node, *args):
    try:
        return node.execute_command(*args)
    except ResponseError as e:
        return e


def _set(node, variable, value):
    assert node.execute_command(
        "FT._DEBUG", "CONTROLLED_VARIABLE", "SET", variable, value) == b"OK"


def _index_version(node):
    """Version of the only index entry in the node's metadata."""
    (version,) = [v for (kind, _), (v, _) in metadata_state(node)[1].items()
                  if kind == "vs_index_schema"]
    return version


class AliasGateTestCase(ValkeySearchClusterTestCaseDebugMode):
    FT_INFO_TIMEOUT_MS = 1000

    def get_config_file_lines(self, testdir, port):
        return super().get_config_file_lines(testdir, port) + [
            f"search.ft-info-timeout-ms {self.FT_INFO_TIMEOUT_MS}"]

    def _primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _all_nodes(self):
        return [node.client for node in self.nodes]

    def _create_indexes(self):
        node0 = self.new_client_for_primary(0)
        for create in (CREATE_TAG_INDEX, CREATE_TAG_INDEX_2):
            assert node0.execute_command(*create) == b"OK"
            IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
                self._primaries(), create[1])


# (controlled variable, value that makes a node old, value that undoes it):
# a node that reports 1.3.0, and one that does not know the question at all,
# as a released node.
OLD_NODE_HOOKS = [
    pytest.param(("ForceModuleVersion", str(RELEASE_1_3_0), "0"),
                 id="reports_1_3_0"),
    pytest.param(("ForceIgnoreModuleVersionOnly", "yes", "no"),
                 id="ignores_question"),
]


class TestFTAliasGateRefusal(AliasGateTestCase):
    """A node reporting a module below the alias release, or one that
    does not know the version question, refuses FT.ALIASADD and
    FT.ALIASUPDATE on every node, with nothing written; FT.ALIASDEL is not
    gated."""

    def _check_refused(self, old_node, hook):
        variable, old_value, reset_value = hook
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._all_nodes(), [b"p", INDEX_NAME.encode()])

        _set(old_node, variable, old_value)
        before = [metadata_state(n) for n in self._all_nodes()]
        for writer in self._primaries():
            for args in (("FT.ALIASADD", "q", INDEX_NAME),
                         ("FT.ALIASUPDATE", "p", INDEX_NAME_2),
                         ("FT.ALIASUPDATE", "q", INDEX_NAME)):
                assert reply_text(_execute(writer, *args)) == GATE_REFUSAL
        assert [metadata_state(n) for n in self._all_nodes()] == before

        assert node0.execute_command("FT.ALIASDEL", "p") == b"OK"
        _wait_for_all_aliases_on_all_nodes(self._all_nodes(), [])

        _set(old_node, variable, reset_value)
        assert node0.execute_command("FT.ALIASADD", "q", INDEX_NAME) == b"OK"

    @pytest.mark.parametrize("hook", OLD_NODE_HOOKS)
    def test_old_primary_refuses_alias_writes(self, hook):
        self._check_refused(self.new_client_for_primary(2), hook)

    @pytest.mark.parametrize("hook", OLD_NODE_HOOKS)
    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True)
    def test_old_replica_refuses_alias_writes(self, hook):
        self._check_refused(
            self.get_replication_group(2).replicas[0].client, hook)


class TestFTAliasGateTimeout(AliasGateTestCase):
    """While one node cannot answer, FT.ALIASADD and FT.ALIASUPDATE time
    out with nothing written; once it answers again they succeed."""

    def test_unreachable_node_blocks_alias_writes(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        sleeper = self.new_client_for_primary(2)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
        before = [metadata_state(n) for n in self._primaries()]

        with ThreadPoolExecutor() as executor:
            # The coordinator answers on the main thread, which DEBUG SLEEP
            # holds well past the 1s gate timeout of both commands.
            sleep = executor.submit(
                sleeper.execute_command, "DEBUG", "SLEEP", 10)
            # Submitting does not mean node2 is asleep yet: wait until a PING
            # to it stalls, or node2 may answer the gate first.
            probe = self.new_client_for_primary(2)
            waiters.wait_for_true(lambda: _stalls(executor, probe))
            replies = [
                _execute(node0, "FT.ALIASADD", "q", INDEX_NAME),
                _execute(node0, "FT.ALIASUPDATE", "p", INDEX_NAME_2),
            ]
            assert not sleep.done()
            assert [metadata_state(n) for n in (node0, node1)] == before[:2]
            sleep.result()

        assert [reply_text(r) for r in replies] == [TIMEOUT_ERR, TIMEOUT_ERR]
        assert [metadata_state(n) for n in self._primaries()] == before
        assert node0.execute_command("FT.ALIASADD", "q", INDEX_NAME) == b"OK"
        assert node0.execute_command(
            "FT.ALIASUPDATE", "p", INDEX_NAME_2) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(),
            [b"p", INDEX_NAME_2.encode(), b"q", INDEX_NAME.encode()])


class TestFTAliasGateWritesPaused(AliasGateTestCase):
    """A writer whose writes are paused by the time the gate passes
    refuses FT.ALIASADD with nothing written, rather than replicating
    FT.INTERNAL_UPDATE during the pause."""

    FT_INFO_TIMEOUT_MS = 10000

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True)
    def test_paused_writer_refuses_alias_write(self):
        self._create_indexes()
        writer = self.new_client_for_primary(0)
        pauser = self.new_client_for_primary(0)
        before = [metadata_state(n) for n in self._all_nodes()]

        # The gate is held at its pausepoint until the writer is paused.
        assert pauser.execute_command(
            "FT._DEBUG PAUSEPOINT SET alias_version_gate_pausepoint") == b"OK"
        try:
            with ThreadPoolExecutor() as executor:
                add = executor.submit(
                    _execute, writer, "FT.ALIASADD", "q", INDEX_NAME)
                waiters.wait_for_true(lambda: int(pauser.execute_command(
                    "FT._DEBUG PAUSEPOINT TEST alias_version_gate_pausepoint"
                )) > 0)
                assert pauser.execute_command("CLIENT", "PAUSE", 5000,
                                              "WRITE") == b"OK"
                assert pauser.execute_command(
                    "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint"
                ) == b"OK"
                reply = add.result()
        finally:
            pauser.execute_command(
                "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint")

        assert reply_text(reply) == WRITES_PAUSED
        assert pauser.ping()
        assert pauser.execute_command("CLIENT", "UNPAUSE") == b"OK"
        assert [metadata_state(n) for n in self._all_nodes()] == before
        assert writer.execute_command("FT.ALIASADD", "q", INDEX_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._all_nodes(), [b"q", INDEX_NAME.encode()])


class TestFTAliasGatePausepoint(AliasGateTestCase):
    """The version gate has its own pausepoint: while it holds, nothing is
    written; once released, the write goes through."""

    FT_INFO_TIMEOUT_MS = 10000

    def test_gate_held_at_its_pausepoint_writes_nothing(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        before = [metadata_state(n) for n in self._primaries()]
        assert node0.execute_command(
            "FT._DEBUG PAUSEPOINT SET alias_version_gate_pausepoint") == b"OK"
        with ThreadPoolExecutor() as executor:
            add = executor.submit(
                _execute, node0, "FT.ALIASADD", "q", INDEX_NAME)
            waiters.wait_for_true(lambda: int(node0.execute_command(
                "FT._DEBUG PAUSEPOINT TEST alias_version_gate_pausepoint")) > 0)
            assert [metadata_state(n) for n in self._primaries()] == before
            assert node0.execute_command(
                "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint"
            ) == b"OK"
            assert add.result() == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"q", INDEX_NAME.encode()])


INDEX_NAME_3 = "alias_cluster_idx3"
CREATE_TAG_INDEX_3 = [
    "FT.CREATE", INDEX_NAME_3,
    "ON", "HASH",
    "PREFIX", "1", "doc3:",
    "SCHEMA", "category", "TAG",
]
CHANGED_ERR = "Alias or index changed while the command ran; retry"


class TestFTAliasGateChangedDuringGate(AliasGateTestCase):
    """While a node's gate is held, another node changes the alias or the
    target. On pass the held write is refused with the error the command
    would give now, or, if that would succeed, with a retry request, since
    the ACL checks it ran no longer apply. Either way nothing is written."""

    FT_INFO_TIMEOUT_MS = 10000

    def _held(self, node0, other, command, change, settled):
        """Runs `command` on node0 with its gate held, `change` on `other`,
        waits for `settled`, then releases the gate. Returns the reply and
        node0's metadata from before the release."""
        assert node0.execute_command(
            "FT._DEBUG PAUSEPOINT SET alias_version_gate_pausepoint") == b"OK"
        try:
            with ThreadPoolExecutor() as executor:
                held = executor.submit(_execute, node0, *command)
                waiters.wait_for_true(lambda: int(node0.execute_command(
                    "FT._DEBUG PAUSEPOINT TEST alias_version_gate_pausepoint"
                )) > 0)
                assert other.execute_command(*change) == b"OK"
                waiters.wait_for_true(settled)
                before = metadata_state(node0)
                assert node0.execute_command(
                    "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint"
                ) == b"OK"
                return reply_text(held.result()), before
        finally:
            node0.execute_command(
                "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint")

    def test_alias_moved_during_gate_asks_for_retry(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        assert node0.execute_command(*CREATE_TAG_INDEX_3) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self._primaries(), INDEX_NAME_3)
        assert node0.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"

        reply, before = self._held(
            node0, node1, ("FT.ALIASUPDATE", "p", INDEX_NAME_2),
            ("FT.ALIASUPDATE", "p", INDEX_NAME_3),
            lambda: node0.execute_command("FT.ALIASLIST", INDEX_NAME_3)
            == [b"p"])
        assert reply == CHANGED_ERR
        assert metadata_state(node0) == before
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"p", INDEX_NAME_3.encode()])

    def test_target_dropped_during_gate_reports_it(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)

        reply, before = self._held(
            node0, node1, ("FT.ALIASADD", "q", INDEX_NAME_2),
            ("FT.DROPINDEX", INDEX_NAME_2),
            lambda: INDEX_NAME_2.encode()
            not in node0.execute_command("FT._LIST"))
        assert reply == (f"Index with name '{INDEX_NAME_2}' not found in "
                         "database 0")
        assert metadata_state(node0) == before
        _wait_for_all_aliases_on_all_nodes(self._primaries(), [])

    def test_alias_added_during_gate_reports_it(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)

        reply, before = self._held(
            node0, node1, ("FT.ALIASADD", "q", INDEX_NAME_2),
            ("FT.ALIASADD", "q", INDEX_NAME),
            lambda: node0.execute_command("FT.ALIASLIST", INDEX_NAME)
            == [b"q"])
        assert reply == "Alias already exists"
        assert metadata_state(node0) == before
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"q", INDEX_NAME.encode()])


class TestFTAliasNoopUpdateWaits(AliasGateTestCase):
    """An FT.ALIASUPDATE that changes nothing on this node still waits for
    every node to resolve the alias, like one that writes."""

    def test_noop_update_waits_for_every_node(self):
        node0 = self.new_client_for_primary(0)
        lagging = self.new_client_for_primary(1)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self._primaries(), INDEX_NAME)

        _set(lagging, "PauseReconcileApply", "yes")
        try:
            assert reply_text(_execute(
                node0, "FT.ALIASADD", "a", INDEX_NAME)) == TIMEOUT_ERR
            # The alias is live on node0, so the update is a no-op there.
            assert reply_text(_execute(
                node0, "FT.ALIASUPDATE", "a", INDEX_NAME)) == TIMEOUT_ERR
        finally:
            _set(lagging, "PauseReconcileApply", "no")
        settle_metadata(self._primaries())
        assert node0.execute_command(
            "FT.ALIASUPDATE", "a", INDEX_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"a", INDEX_NAME.encode()])


class TestFTAliasStaleTarget(AliasGateTestCase):
    """A node that has not learned the cluster's newer incarnation of
    its target writes an alias against the old one. The other nodes see it
    as dead, so the writer cannot report it confirmed, and it stays dead once
    the writer catches up; a fresh FT.ALIASADD then succeeds."""

    def test_alias_against_stale_target_is_dead(self):
        node0 = self.new_client_for_primary(0)
        stale = self.new_client_for_primary(1)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self._primaries(), INDEX_NAME)

        _set(stale, "PauseReconcileApply", "yes")
        # Both time out: the stale node keeps the old index.
        _execute(node0, "FT.DROPINDEX", INDEX_NAME)
        _execute(node0, *CREATE_TAG_INDEX)
        assert _index_version(node0) > _index_version(stale)

        assert reply_text(_execute(
            stale, "FT.ALIASADD", "p", INDEX_NAME)) == TIMEOUT_ERR
        for node in (node0, self.new_client_for_primary(2)):
            assert node.execute_command("FT.ALIASLIST", INDEX_NAME) == []
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", "p")

        _set(stale, "PauseReconcileApply", "no")
        settle_metadata(self._primaries())
        assert _index_version(stale) == _index_version(node0)
        for node in self._primaries():
            assert any(kind == "vs_alias" for kind, _ in metadata_state(node)[1])
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", "p")
        _wait_for_all_aliases_on_all_nodes(self._primaries(), [])

        assert stale.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"p", INDEX_NAME.encode()])


GATE_REPLICA = "Node became a replica while the command ran"


class TestFTAliasFailoverDuringGate(AliasGateTestCase):
    """A writer demoted by a failover while its version gate is held
    refuses FT.ALIASADD with nothing written."""

    FT_INFO_TIMEOUT_MS = 10000

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True)
    def test_writer_demoted_during_gate_writes_nothing(self):
        self._create_indexes()
        rg = self.get_replication_group(0)
        node0, replica = rg.primary.client, rg.replicas[0].client
        writer = rg.primary.server.get_new_client()
        before = [metadata_state(n) for n in self._all_nodes()]

        assert node0.execute_command(
            "FT._DEBUG PAUSEPOINT SET alias_version_gate_pausepoint") == b"OK"
        try:
            with ThreadPoolExecutor() as executor:
                add = executor.submit(
                    _execute, writer, "FT.ALIASADD", "q", INDEX_NAME)
                waiters.wait_for_true(lambda: int(node0.execute_command(
                    "FT._DEBUG PAUSEPOINT TEST alias_version_gate_pausepoint"
                )) > 0)
                assert replica.execute_command("CLUSTER", "FAILOVER") == b"OK"
                waiters.wait_for_true(
                    lambda: node0.info("replication")["role"] == "slave")
                assert node0.execute_command(
                    "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint"
                ) == b"OK"
                reply = add.result()
        finally:
            node0.execute_command(
                "FT._DEBUG PAUSEPOINT RESET alias_version_gate_pausepoint")

        assert reply_text(reply) == GATE_REPLICA
        assert [metadata_state(n) for n in self._all_nodes()] == before


class TestFTAliasUnsentBroadcast(AliasGateTestCase):
    """A writer that sends no metadata broadcast keeps the alias to itself,
    so FT.ALIASADD times out; its next broadcast spreads the alias."""

    def test_unsent_broadcast_times_out_then_converges(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        peers = self._primaries()[1:]
        before = [metadata_state(n) for n in peers]

        _set(node0, "PauseMetadataBroadcastSend", "yes")
        try:
            reply = _execute(node0, "FT.ALIASADD", "q", INDEX_NAME)
            assert node0.execute_command("FT.ALIASLIST", INDEX_NAME) == [b"q"]
            assert [metadata_state(n) for n in peers] == before
        finally:
            _set(node0, "PauseMetadataBroadcastSend", "no")

        assert reply_text(reply) == TIMEOUT_ERR
        assert node0.execute_command("FT._DEBUG", "BROADCAST_METADATA") == b"OK"
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"q", INDEX_NAME.encode()])


class TestFTAliasTargetChangedDuringWait(AliasGateTestCase):
    """The target is dropped, or dropped and re-created, after FT.ALIASADD
    wrote the alias but before its consistency wait ends: the wait times out
    and the alias is dead on every node."""

    FT_INFO_TIMEOUT_MS = 5000

    @pytest.mark.parametrize("change", [
        pytest.param([("FT.DROPINDEX", INDEX_NAME)], id="drop"),
        pytest.param([("FT.DROPINDEX", INDEX_NAME), CREATE_TAG_INDEX],
                     id="drop_and_recreate"),
    ])
    def test_target_changed_during_wait_kills_alias(self, change):
        node0 = self.new_client_for_primary(0)
        changer = self.new_client_for_primary(2)
        assert node0.execute_command(*CREATE_TAG_INDEX) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self._primaries(), INDEX_NAME)
        index_key = ("vs_index_schema", INDEX_NAME)

        # The changer never learns the alias, so the wait's first round, held
        # at the pausepoint, cannot succeed.
        _set(changer, "PauseReconcileApply", "yes")
        assert node0.execute_command(
            "FT._DEBUG PAUSEPOINT SET fanout_remote_pausepoint") == b"OK"
        try:
            with ThreadPoolExecutor() as executor:
                add = executor.submit(
                    _execute, node0, "FT.ALIASADD", "q", INDEX_NAME)
                waiters.wait_for_true(lambda: int(node0.execute_command(
                    "FT._DEBUG PAUSEPOINT TEST fanout_remote_pausepoint")) > 0)
                assert ("vs_alias", "q") in metadata_state(node0)[1]
                for command in change:
                    assert changer.execute_command(*command) == b"OK"
                waiters.wait_for_true(
                    lambda: metadata_state(node0)[1][index_key]
                    == metadata_state(changer)[1][index_key])
                assert not add.done()
                _set(changer, "PauseReconcileApply", "no")
                assert node0.execute_command(
                    "FT._DEBUG PAUSEPOINT RESET fanout_remote_pausepoint"
                ) == b"OK"
                reply = add.result()
        finally:
            node0.execute_command(
                "FT._DEBUG PAUSEPOINT RESET fanout_remote_pausepoint")
            _set(changer, "PauseReconcileApply", "no")

        assert reply_text(reply) == TIMEOUT_ERR
        settle_metadata(self._primaries())
        for node in self._primaries():
            assert ("vs_alias", "q") in metadata_state(node)[1]
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", "q")
        _wait_for_all_aliases_on_all_nodes(self._primaries(), [])


class TestFTAliasPeerRejectsMetadata(AliasGateTestCase):
    """A peer that rejects incoming metadata keeps its own unchanged and
    does not learn the alias, so FT.ALIASADD times out; once it accepts
    metadata again, the alias converges."""

    @staticmethod
    def _failures(node):
        return int(node.info("SEARCH")["search_metadata_validation_failures_cnt"])

    def test_rejecting_peer_converges_after(self):
        self._create_indexes()
        node0 = self.new_client_for_primary(0)
        rejecting = self.new_client_for_primary(2)
        before = metadata_state(rejecting)
        failures = self._failures(rejecting)

        _set(rejecting, "ForceMetadataValidationFailure", "yes")
        try:
            assert reply_text(_execute(
                node0, "FT.ALIASADD", "q", INDEX_NAME)) == TIMEOUT_ERR
            waiters.wait_for_true(
                lambda: self._failures(rejecting) > failures)
            assert metadata_state(rejecting) == before
            assert rejecting.execute_command("FT.ALIASLIST", INDEX_NAME) == []
            with pytest.raises(ResponseError):
                rejecting.execute_command("FT.INFO", "q")
            assert FTInfoParser(rejecting.execute_command(
                "FT.INFO", INDEX_NAME)).index_name == INDEX_NAME
        finally:
            _set(rejecting, "ForceMetadataValidationFailure", "no")

        settle_metadata(self._primaries())
        _wait_for_all_aliases_on_all_nodes(
            self._primaries(), [b"q", INDEX_NAME.encode()])
        assert FTInfoParser(rejecting.execute_command(
            "FT.INFO", "q")).index_name == INDEX_NAME
