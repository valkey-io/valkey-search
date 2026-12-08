from valkey_search_test_case import ValkeySearchClusterTestCaseDebugMode
from valkey.cluster import ValkeyCluster
from valkey.client import Valkey
from valkeytestframework.conftest import resource_port_tracker
from valkey.exceptions import ResponseError
import threading
import pytest
from test_fanout_base import MAX_RETRIES
from valkeytestframework.util import waiters

def create_index_on_node(node, node_id, index_name, results, exceptions, barrier):
    try:
        if barrier:
            barrier.wait()
        if node_id == 0:
            result = node.execute_command(
                "FT.CREATE", index_name,
                "ON", "HASH",
                "PREFIX", "1", "doc:",
                "SCHEMA", "price", "NUMERIC"
            )
        else:
            result = node.execute_command(
                "FT.CREATE", index_name,
                "ON", "HASH", 
                "PREFIX", "1", "doc:",
                "SCHEMA", "embedding", "VECTOR", "FLAT", 
                 "6", "TYPE", "FLOAT32", "DIM", "2", 
                "DISTANCE_METRIC", "L2"
        )
        results[node_id] = result
    except Exception as e:
        exceptions[node_id] = e

class TestFTCreateConsistency(ValkeySearchClusterTestCaseDebugMode):

    def test_success_creation(self):
        cluster: ValkeyCluster = self.new_cluster_client()
        node0: Valkey = self.new_client_for_primary(0)
        index_name = "index1"

        assert node0.execute_command(
            "FT.CREATE", index_name,
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
        ) == b"OK"
    
    def test_create_force_index_name_error_retry(self):
        cluster: ValkeyCluster = self.new_cluster_client()
        node0: Valkey = self.new_client_for_primary(0)
        node1: Valkey = self.new_client_for_primary(1)
        index_name = "index1"

        retry_count_before = node0.info("SEARCH")["search_info_fanout_retry_count"]

        assert node1.execute_command("FT._DEBUG CONTROLLED_VARIABLE SET ForceIndexNotFoundError 3") == b"OK"

        assert node0.execute_command(
            "FT.CREATE", index_name,
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
        ) == b"OK"

        retry_count_after = node0.info("SEARCH")["search_info_fanout_retry_count"]

        assert retry_count_before + 3 == retry_count_after, f"Expected retry_count increment by 3, got {retry_count_after - retry_count_before}"

    def test_duplicate_creation(self):
        cluster: ValkeyCluster = self.new_cluster_client()
        node0: Valkey = self.new_client_for_primary(0)
        node1: Valkey = self.new_client_for_primary(1)
        index_name = "index1"
        results = {}
        exceptions = {}
        
        create_index_on_node(node0, 0, index_name, results, exceptions, None)
        create_index_on_node(node1, 1, index_name, results, exceptions, None)
        res = str(results[0])
        err = str(exceptions[1])
        assert "OK" in res
        assert "Index index1 in database 0 already exists" in err

    # create same index name with different schema on two nodes concurrently
    # one command should success and other one should fail
    def test_concurrent_creation(self):
        cluster: ValkeyCluster = self.new_cluster_client()
        node0: Valkey = self.new_client_for_primary(0)
        node1: Valkey = self.new_client_for_primary(1)
        index_name = "index1"
        
        # Store results from both threads
        results = {}
        exceptions = {}
        
        # Barrier to synchronize thread execution
        barrier = threading.Barrier(2)
        # Create and start threads
        thread0 = threading.Thread(
            target=create_index_on_node, 
            args=(node0, 0, index_name, results, exceptions, barrier)
        )
        thread1 = threading.Thread(
            target=create_index_on_node, 
            args=(node1, 1, index_name, results, exceptions, barrier)
        )
        thread0.start()
        thread1.start()
        # Wait for both threads to complete
        thread0.join()
        thread1.join()

        print(results)
        print(exceptions)

        res = next(iter(results.values()))
        err = next(iter(exceptions.values()))
        assert "OK" in str(res)
        assert "Unable to contact all cluster members" in str(err)
    
    # simulate a remote node failure, should return error
    def test_create_timeout(self):
        cluster = self.new_cluster_client()
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        index_name = "index1"

        # force timeout by enabling continuous remote failure
        assert node1.execute_command(
            "FT._DEBUG CONTROLLED_VARIABLE SET ForceRemoteFailCount ", 
            MAX_RETRIES
        ) == b"OK"
        
        with pytest.raises(ResponseError) as excinfo:
            node0.execute_command(
            "FT.CREATE", index_name,
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
            )

        assert "Unable to contact all cluster members" in str(excinfo.value)

        assert node1.execute_command(
            "FT._DEBUG CONTROLLED_VARIABLE SET ForceRemoteFailCount 0", 
        ) == b"OK"

    def test_create_while_remote_writes_paused(self):
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        index_name = "index1"

        # Without AOF or a replica the server skips propagating the
        # FT.INTERNAL_UPDATE that node1 replicates, and the crash needs that.
        node1.config_set("appendonly", "yes")
        # Longer than FT.CREATE's consistency check, so node1 is still paused
        # when the check gives up.
        assert node1.execute_command("CLIENT", "PAUSE", 8000, "WRITE") == b"OK"
        with pytest.raises(ResponseError) as excinfo:
            node0.execute_command(
                "FT.CREATE", index_name,
                "ON", "HASH",
                "PREFIX", "1", "doc:",
                "SCHEMA", "price", "NUMERIC"
            )
        assert "Unable to contact all cluster members" in str(excinfo.value)
        assert node1.ping()
        assert index_name.encode() not in node1.execute_command("FT._LIST")

        waiters.wait_for_true(
            lambda: index_name.encode() in node1.execute_command("FT._LIST"),
            timeout=60,
        )
