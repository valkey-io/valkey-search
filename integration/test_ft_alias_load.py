"""
Aliases across loads: replica full sync with the coordinator and standalone,
and an RDB written without the coordinator loaded with it.
"""

import os

import pytest
from valkey import ResponseError
from valkey_search_test_case import (
    ValkeySearchClusterTestCaseDebugMode,
    ValkeySearchTestCaseDebugMode,
)
from valkeytestframework.conftest import resource_port_tracker  # noqa: F401
from valkeytestframework.util import waiters
from test_ft_alias_cluster import (
    CREATE_TAG_INDEX,
    CREATE_TAG_INDEX_2,
    INDEX_NAME,
    INDEX_NAME_2,
    _flat_all_aliases,
    _wait_for_all_aliases_on_all_nodes,
)
from utils import IndexingTestHelper

COORDINATOR_FLAG = " --use-coordinator"
DISKLESS_SYNC = [
    "repl-diskless-sync yes",
    "repl-diskless-sync-delay 0",
    "repl-diskless-load swapdb",
]


def _full_syncs(primary):
    return int(primary.info("stats")["sync_full"])


def _force_full_sync(primary, replica):
    """A new replication id makes the replica's reconnect a full sync."""
    before = _full_syncs(primary)
    primary.execute_command("DEBUG", "change-repl-id")
    primary.execute_command("CLIENT", "KILL", "TYPE", "replica")
    waiters.wait_for_true(lambda: _full_syncs(primary) > before)
    waiters.wait_for_true(lambda: replica.info("replication")[
        "master_link_status"] == "up")


def _create_with_aliases(primary):
    for create in (CREATE_TAG_INDEX, CREATE_TAG_INDEX_2):
        assert primary.execute_command(*create) == b"OK"
    assert primary.execute_command("FT.ALIASADD", "p", INDEX_NAME) == b"OK"
    assert primary.execute_command("FT.ALIASADD", "q", INDEX_NAME_2) == b"OK"


EXPECTED = [b"p", INDEX_NAME.encode(), b"q", INDEX_NAME_2.encode()]


class TestFTAliasReplicaFullSyncCoordinator(
        ValkeySearchClusterTestCaseDebugMode):
    """A replica's full sync rebuilds its aliases from the synced
    metadata only: live aliases come through, and an alias deleted while it
    was away is gone."""

    REPLICAS_COUNT = 1

    def get_config_file_lines(self, testdir, port):
        # The alias checks wait for every node, the stopped replica too.
        return super().get_config_file_lines(testdir, port) + [
            "search.ft-info-timeout-ms 1000"]

    def test_full_sync_drops_alias_deleted_while_replica_was_away(self):
        rg = self.get_replication_group(0)
        primary, replica_node = rg.primary.client, rg.replicas[0]
        _create_with_aliases(primary)
        _wait_for_all_aliases_on_all_nodes([replica_node.client], EXPECTED)

        # The replica's own RDB still holds p.
        replica_node.client.execute_command("SAVE")
        replica_node.server.exit(False)
        try:
            primary.execute_command("FT.ALIASDEL", "p")
        except ResponseError as e:
            # The stopped replica cannot confirm the delete.
            assert "Unable to contact all cluster members" in str(e)
        before = _full_syncs(primary)
        primary.execute_command("DEBUG", "change-repl-id")
        replica_node.server.start()
        replica = replica_node.server.get_new_client()
        waiters.wait_for_true(lambda: _full_syncs(primary) > before)
        waiters.wait_for_true(lambda: replica.info("replication")[
            "master_link_status"] == "up")

        expected = [b"q", INDEX_NAME_2.encode()]
        _wait_for_all_aliases_on_all_nodes([primary, replica], expected)
        with pytest.raises(ResponseError):
            replica.execute_command("FT.INFO", "p")
        # The live alias came through the full sync.
        info = list(replica.execute_command("FT.INFO", "q"))
        assert info[info.index(b"index_name") + 1] == INDEX_NAME_2.encode()


class TestFTAliasReplicaFullSyncStandalone(ValkeySearchTestCaseDebugMode):
    """A standalone replica's diskless full sync swaps in the staged
    aliases with the staged indexes."""

    def get_config_file_lines(self, testdir, port):
        return super().get_config_file_lines(testdir, port) + DISKLESS_SYNC

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True)
    def test_diskless_full_sync_keeps_aliases(self):
        primary, replica = self.rg.primary.client, self.rg.replicas[0].client
        _create_with_aliases(primary)
        _wait_for_all_aliases_on_all_nodes([replica], EXPECTED)

        _force_full_sync(primary, replica)
        _wait_for_all_aliases_on_all_nodes([replica], EXPECTED)


class ModeSwitchTestCase(ValkeySearchClusterTestCaseDebugMode):
    CLUSTER_SIZE = 1
    COORDINATOR_AT_START = True

    def get_config_file_lines(self, testdir, port):
        # The WARNING names the aliases only when user data is logged.
        lines = super().get_config_file_lines(testdir, port) + [
            "search.hide-user-data-from-log no"]
        if self.COORDINATOR_AT_START:
            return lines
        return [line.replace(COORDINATOR_FLAG, "") for line in lines]

    def _save_and_restart(self, coordinator):
        primary = self.get_primary(0)
        client = self.new_client_for_primary(0)
        _create_with_aliases(client)
        client.execute_command("HSET", "doc:1", "category", "books")
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, INDEX_NAME)
        assert _flat_all_aliases(client) == EXPECTED
        client.execute_command("SAVE")

        module = f"loadmodule {os.getenv('MODULE_PATH')}"
        with open(primary.conf_file) as f:
            lines = f.read().splitlines()
        with open(primary.conf_file, "w") as f:
            for line in lines:
                if line.startswith(module):
                    line = line.replace(COORDINATOR_FLAG, "")
                    if coordinator:
                        line += COORDINATOR_FLAG
                f.write(line + "\n")
        primary.restart(remove_rdb=False)
        client = self.new_client_for_primary(0)
        waiters.wait_for_true(lambda: client.ping())
        IndexingTestHelper.wait_for_indexing_complete_on_node(
            client, INDEX_NAME)
        return client

    def _check_indexes_without_aliases(self, client):
        assert sorted(IndexingTestHelper.get_ft_list(client)) == sorted(
            [INDEX_NAME, INDEX_NAME_2])
        assert _flat_all_aliases(client) == []
        for alias in ("p", "q"):
            with pytest.raises(ResponseError):
                client.execute_command("FT.INFO", alias)
        result = client.execute_command(
            "FT.SEARCH", INDEX_NAME, "@category:{books}")
        assert result[0] == 1 and result[1] == b"doc:1"


class TestFTAliasStandaloneRdbWithCoordinator(ModeSwitchTestCase):
    """An RDB written without the coordinator, loaded with it: the
    indexes load, their aliases are dropped with a WARNING naming each."""

    COORDINATOR_AT_START = False

    def test_aliases_dropped_with_warning(self):
        client = self._save_and_restart(coordinator=True)
        self._check_indexes_without_aliases(client)
        node = self.nodes[0]
        for alias, index in (("p", INDEX_NAME), ("q", INDEX_NAME_2)):
            assert node.does_logfile_contains(
                f"Ignoring alias {alias} of index {index} from an RDB written "
                "without the coordinator")

