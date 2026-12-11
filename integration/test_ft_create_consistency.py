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
        fetched_before = node1.info("SEARCH")[
            "search_coordinator_client_get_global_metadata_success_count"]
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
        # The check asked node1 every few milliseconds during the pause; the
        # deferred fetch must not have been repeated on each round.
        assert node1.info("SEARCH")[
            "search_coordinator_client_get_global_metadata_success_count"
        ] - fetched_before <= 5

        waiters.wait_for_true(
            lambda: index_name.encode() in node1.execute_command("FT._LIST"),
            timeout=60,
        )

    def test_create_with_lost_metadata_broadcast(self):
        node0: Valkey = self.new_client_for_primary(0)
        node1: Valkey = self.new_client_for_primary(1)
        index_name = "index1"
        node1_id = node1.execute_command("CLUSTER", "MYID")
        reconciled_before = node1.info("SEARCH")[
            "search_coordinator_metadata_reconciliation_completed_count"]

        # Same pipeline, so the bus link to node1 is still down when
        # FT.CREATE broadcasts and node1 never hears of the new index. Only
        # the consistency check can then catch node1 up; the short check
        # timeout makes a failure quick.
        node0.execute_command(
            "CONFIG", "SET", "search.ft-info-timeout-ms", "500")
        for node in self.get_all_primary_clients():
            assert node.execute_command(
                "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
                "SkipPeriodicMetadataBroadcast", "yes") == b"OK"
        pipe = node0.pipeline(transaction=False)
        pipe.execute_command("DEBUG", "CLUSTERLINK", "KILL", "to", node1_id)
        pipe.execute_command(
            "FT.CREATE", index_name,
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
        )
        kill_result, create_result = pipe.execute(raise_on_error=False)

        assert kill_result == b"OK"
        assert create_result == b"OK", f"FT.CREATE failed: {create_result}"
        assert index_name.encode() in node1.execute_command("FT._LIST")
        assert node1.info("SEARCH")[
            "search_coordinator_metadata_reconciliation_completed_count"
        ] > reconciled_before

    def test_create_fetches_once_per_peer(self):
        node0: Valkey = self.new_client_for_primary(0)
        peers = [self.new_client_for_primary(i) for i in (1, 2)]
        key = "search_coordinator_metadata_reconciliation_completed_count"
        before = [peer.info("SEARCH")[key] for peer in peers]

        assert node0.execute_command(
            "FT.CREATE", "index1",
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
        ) == b"OK"

        # The broadcast and the check both tell a peer about the new index,
        # and each fetch copies all metadata on both nodes.
        after = [peer.info("SEARCH")[key] for peer in peers]
        assert [a - b for a, b in zip(after, before)] == [1, 1]

    def test_concurrent_creation_does_not_refetch(self):
        nodes = [self.new_client_for_primary(i) for i in range(3)]
        key = "search_coordinator_server_get_global_metadata_success_count"
        before = sum(node.info("SEARCH")[key] for node in nodes)
        results = {}
        exceptions = {}
        # Holding back metadata messages lets both nodes create their own
        # index1 before either hears of the other's, so the race always
        # happens instead of depending on thread timing.
        for node in nodes:
            node.execute_command(
                "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
                "PauseHandleClusterMessage", "yes")
        threads = [
            threading.Thread(
                target=create_index_on_node,
                args=(nodes[i], i, "index1", results, exceptions, None))
            for i in (0, 1)
        ]
        for thread in threads:
            thread.start()
        waiters.wait_for_true(
            lambda: all(b"index1" in nodes[i].execute_command("FT._LIST")
                        for i in (0, 1)))
        for node in nodes:
            node.execute_command(
                "FT._DEBUG", "CONTROLLED_VARIABLE", "SET",
                "PauseHandleClusterMessage", "no")
        for thread in threads:
            thread.join()
        assert len(results) == 1 and "OK" in str(next(iter(results.values())))
        assert len(exceptions) == 1
        assert "Unable to contact all cluster members" in str(
            next(iter(exceptions.values())))

        # The losing node's check keeps resending a header that no longer
        # matches anyone's, every few milliseconds for the whole timeout.
        served = sum(node.info("SEARCH")[key] for node in nodes) - before
        assert served <= 10, f"{served} metadata fetches"

    def test_create_after_short_remote_write_pause(self):
        node0 = self.new_client_for_primary(0)
        node1 = self.new_client_for_primary(1)
        # Shorter than FT.CREATE's consistency check, so node1 must catch up
        # from the check once the pause ends.
        assert node1.execute_command("CLIENT", "PAUSE", 500, "WRITE") == b"OK"
        assert node0.execute_command(
            "FT.CREATE", "index1",
            "ON", "HASH",
            "PREFIX", "1", "doc:",
            "SCHEMA", "price", "NUMERIC"
        ) == b"OK"
        assert b"index1" in node1.execute_command("FT._LIST")
