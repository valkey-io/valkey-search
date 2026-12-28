"""Check which indexes survive a drop on a stock 1.3.0 peer."""

import os
from pathlib import Path

import pytest
from valkey.client import Valkey
from valkeytestframework.conftest import resource_port_tracker  # noqa: F401
from valkeytestframework.util import waiters

from utils import cleanup_module_binary, extract_old_module, skip_if_san_build
from valkey_search_test_case import ValkeySearchClusterTestCase


class ReleasePeerTestCase(ValkeySearchClusterTestCase):
    OLD_PRIMARY = 1
    REPLICAS_COUNT = 0

    @pytest.fixture(autouse=True)
    def clean_up_old_module(self):
        yield
        cleanup_module_binary(getattr(self, "old_module", None))

    def get_config_file_lines(self, testdir, port):
        lines = super().get_config_file_lines(testdir, port)
        # The harness starts the primaries in order.
        if len(self.replication_groups) == self.OLD_PRIMARY:
            skip_if_san_build()
            self.old_module = extract_old_module(testdir, "1.3.0")
            writer = f"loadmodule {os.environ['MODULE_PATH']} --use-coordinator"
            lines[lines.index(writer)] = f"loadmodule {self.old_module} --use-coordinator"
        return lines

    @staticmethod
    def create(client, name):
        assert client.execute_command(
            "FT.CREATE", name, "ON", "HASH", "PREFIX", 1, name + b":",
            "SCHEMA", "tag", "TAG",
        ) == b"OK"


class TestDeleteMarkerCompatibility(ReleasePeerTestCase):
    CLUSTER_SIZE = 2

    def test_drop_preserves_other_database_and_literal_name(self):
        # Every create and drop originates on the same primary.
        indexes = [(0, b"products"), (0, b"{1}idx"), (1, b"idx"),
                   (0, b"{0}{1}idx")]
        remaining = {0: set(), 1: set()}

        def clients(node):
            server = self.get_primary(node)
            return {db: Valkey(host=server.bind_ip, port=server.port, db=db)
                    for db in remaining}

        writer, reader = clients(0), clients(1)

        def check_both_nodes():
            for node in (writer, reader):
                for db, expected in remaining.items():
                    waiters.wait_for_equal(
                        lambda: set(node[db].execute_command("FT._LIST")), expected,
                        timeout=20,
                    )

        def drop(db, name):
            assert writer[db].execute_command("FT.DROPINDEX", name) == b"OK"
            remaining[db].remove(name)
            check_both_nodes()

        try:
            for db, name in indexes:
                self.create(writer[db], name)
                remaining[db].add(name)
            check_both_nodes()

            drop(0, b"{1}idx")
            self.create(writer[0], b"{1}idx")
            remaining[0].add(b"{1}idx")
            check_both_nodes()
            drop(1, b"idx")
            drop(0, b"{0}{1}idx")
            drop(0, b"{1}idx")
            drop(0, b"products")
        finally:
            for conn in (*writer.values(), *reader.values()):
                conn.close()

    def test_release_drops_plain_names_on_a_fixed_peer(self):
        writer = self.get_primary(1)
        reader = self.get_primary(0)
        for db, name in [(0, b"products"), (1, b"idx")]:
            with Valkey(host=writer.bind_ip, port=writer.port, db=db) as old, \
                 Valkey(host=reader.bind_ip, port=reader.port, db=db) as fixed:
                self.create(old, name)
                waiters.wait_for_equal(lambda: fixed.execute_command("FT._LIST"),
                                       [name], timeout=20)
                assert old.execute_command("FT.DROPINDEX", name) == b"OK"
                waiters.wait_for_equal(lambda: fixed.execute_command("FT._LIST"),
                                       [], timeout=20)

    def test_old_peer_reloads_its_rdb_after_drop(self):
        writer = self.client_for_primary(0)
        reader = self.client_for_primary(1)
        self.create(writer, b"{1}idx")
        self.create(writer, b"{0}{1}idx")
        waiters.wait_for_equal(lambda: set(reader.execute_command("FT._LIST")),
                               {b"{1}idx", b"{0}{1}idx"}, timeout=20)
        assert writer.execute_command("FT.DROPINDEX", "{0}{1}idx") == b"OK"
        waiters.wait_for_equal(lambda: reader.execute_command("FT._LIST"),
                               [b"{1}idx"], timeout=20)
        assert reader.execute_command("SAVE")
        # The survivor must come from the RDB, even with the writer offline.
        self.get_primary(0).exit(cleanup=False)
        self.get_primary(1).restart(remove_rdb=False)
        with self.new_client_for_primary(1) as restarted:
            assert restarted.execute_command("FT._LIST") == [b"{1}idx"]


class TestUpgradeFromReleaseBackup(ReleasePeerTestCase):
    CLUSTER_SIZE = 1
    OLD_PRIMARY = 0

    def test_restore_then_drop_the_surviving_literal_name(self):
        client = self.client_for_primary(0)
        self.create(client, b"{1}idx")
        self.create(client, b"{0}{1}idx")
        assert client.execute_command("FT.DROPINDEX", "{0}{1}idx") == b"OK"
        assert client.execute_command("SAVE")

        config = Path(client.info("server")["config_file"])
        contents = config.read_text()
        old = f"loadmodule {self.old_module} --use-coordinator"
        assert contents.count(old) == 1
        config.write_text(contents.replace(old, f"loadmodule {os.environ['MODULE_PATH']} --use-coordinator"))
        self.get_primary(0).restart(remove_rdb=False)
        with self.new_client_for_primary(0) as restarted:
            assert restarted.execute_command("FT._LIST") == [b"{1}idx"]
            assert restarted.execute_command("FT.DROPINDEX", "{1}idx") == b"OK"
            assert restarted.execute_command("FT._LIST") == []
