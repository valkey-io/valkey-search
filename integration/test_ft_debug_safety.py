import pytest
from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker


class TestFTDebugSafety(ValkeySearchTestCaseDebugMode):

    @pytest.mark.parametrize("subcommand", [
        ["PREFIX", "a"],
        ["SUFFIX", "a"],
        ["STEM", "a"],
        ["LEXER", "a"],
    ])
    def test_textinfo_without_text_field_errors(self, subcommand):
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "SCHEMA", "t", "TAG")
        with pytest.raises(ResponseError, match="no TEXT fields"):
            client.execute_command("FT._DEBUG", "TEXTINFO", "idx", *subcommand)
        assert client.ping()

    def test_show_metadata_without_coordinator_errors(self):
        client: Valkey = self.server.get_new_client()
        with pytest.raises(ResponseError, match="Coordinator is not enabled"):
            client.execute_command("FT._DEBUG", "SHOW_METADATA")
        assert client.ping()

    @pytest.mark.parametrize("args", [["NOSUCH"], ["NOSUCH", "extra"]])
    def test_unknown_subcommand_errors(self, args):
        client: Valkey = self.server.get_new_client()
        with pytest.raises(ResponseError, match="Unknown subcommand: NOSUCH"):
            client.execute_command("FT._DEBUG", *args)
        assert client.ping()

    def test_search_user_cannot_run_debug(self):
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "ACL SETUSER u on >p ~public:* -@all +@search")
        client.execute_command("AUTH u p")
        with pytest.raises(ResponseError, match="(?i)no permissions"):
            client.execute_command("FT._DEBUG", "SHOW_INDEXSCHEMAS")
