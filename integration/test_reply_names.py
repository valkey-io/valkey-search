"""Names that users choose must not break the RESP reply.

A RESP simple string ends at the first CR LF, so a name holding one ends the
string early and the client reads the rest as more replies. The next replies
on the connection then answer earlier commands. Every name is replied with CR
and LF escaped as `\\r` and `\\n`, as Redis 8.8.4 does in FT._LIST and FT.INFO.
"""

import time

from valkey.client import Valkey
from valkey_search_test_case import (
    ValkeySearchClusterTestCase,
    ValkeySearchTestCaseBase,
)
from valkeytestframework.conftest import resource_port_tracker

FIELD = b"evil\r\n+INJECTED"
ESCAPED_FIELD = b"evil\\r\\n+INJECTED"
INDEX = b"n\r\n+X"
ESCAPED_INDEX = b"n\\r\\n+X"


def create_index(client: Valkey):
    assert (
        client.execute_command(
            "FT.CREATE", INDEX, "ON", "HASH", "PREFIX", "1", b"p\r\n+P",
            "SCHEMA", b"f\r\n+F", "AS", "a", "TAG", "t", "TAG",
        )
        == b"OK"
    )


def info_value(reply, name):
    return reply[reply.index(name) + 1]


def identifier_of(info, attribute_alias):
    for attribute in info_value(info, b"attributes"):
        if info_value(attribute, b"attribute") == attribute_alias:
            return info_value(attribute, b"identifier")


def assert_connection_in_step(client: Valkey):
    assert client.ping() is True
    assert client.echo("after") == b"after"


class TestReplyNames(ValkeySearchTestCaseBase):

    def test_aggregate_column_name_with_crlf(self):
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "k:", "SCHEMA",
            "t", "TAG",
        )
        client.hset("k:1", mapping={"t": "a", FIELD: "v"})
        time.sleep(0.2)
        reply = client.execute_command(
            "FT.AGGREGATE", "i", "*", "LOAD", "*", "DIALECT", "2"
        )
        assert reply[0] == 1
        row = dict(zip(reply[1][::2], reply[1][1::2]))
        assert row == {b"t": b"a", ESCAPED_FIELD: b"v"}
        assert_connection_in_step(client)

    def test_index_names_with_crlf_are_escaped(self):
        client: Valkey = self.server.get_new_client()
        create_index(client)
        assert client.execute_command("FT._LIST") == [ESCAPED_INDEX]
        assert_connection_in_step(client)
        info = client.execute_command("FT.INFO", INDEX)
        assert info_value(info, b"index_name") == ESCAPED_INDEX
        definition = info_value(info, b"index_definition")
        assert info_value(definition, b"prefixes") == [b"p\\r\\n+P"]
        assert identifier_of(info, b"a") == b"f\\r\\n+F"
        assert_connection_in_step(client)


class TestReplyNamesCluster(ValkeySearchClusterTestCase):

    def test_aggregate_column_name_with_crlf(self):
        cluster = self.new_cluster_client()
        cluster.execute_command(
            "FT.CREATE", "i", "ON", "HASH", "PREFIX", "1", "k:", "SCHEMA",
            "t", "TAG",
        )
        for i in range(6):
            cluster.hset(f"k:{i}", mapping={"t": "a", FIELD: "v"})
        time.sleep(0.5)
        client: Valkey = self.new_client_for_primary(0)
        reply = client.execute_command(
            "FT.AGGREGATE", "i", "*", "LOAD", "*", "DIALECT", "2"
        )
        assert reply[0] == 6
        for record in reply[1:]:
            assert dict(zip(record[::2], record[1::2])) == {
                b"t": b"a", ESCAPED_FIELD: b"v",
            }
        assert_connection_in_step(client)

    def test_index_names_with_crlf_are_escaped(self):
        create_index(self.new_cluster_client())
        client: Valkey = self.new_client_for_primary(0)
        for scope in ("PRIMARY", "CLUSTER"):
            info = client.execute_command("FT.INFO", INDEX, scope)
            assert info_value(info, b"index_name") == ESCAPED_INDEX
            assert identifier_of(info, b"a") == b"f\\r\\n+F"
            assert_connection_in_step(client)
