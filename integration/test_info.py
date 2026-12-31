import struct
import time
from valkeytestframework.util.waiters import *
from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchClusterTestCase, ValkeySearchTestCaseBase, ValkeySearchTestCaseDebugMode
from indexes import *
from ft_info_parser import FTInfoParser
from valkeytestframework.conftest import resource_port_tracker
import pytest
import os
import platform


class TestVSSBasic(ValkeySearchTestCaseBase):

    def test_info_fields_present(self):
        client: Valkey = self.server.get_new_client()
        # Validate that the info fields are present.
        info_data = client.info("SEARCH")

        integer_fields = [
            "search_query_queue_size",
            "search_writer_queue_size",
            "search_worker_pool_suspend_cnt",
            "search_writer_resumed_cnt",
            "search_reader_resumed_cnt",
            "search_writer_suspension_expired_cnt",
            "search_rdb_load_success_cnt",
            "search_rdb_load_failure_cnt",
            "search_rdb_save_success_cnt",
            "search_rdb_save_failure_cnt",
            "search_successful_requests_count",
            "search_failure_requests_count",
            "search_hybrid_requests_count",
            "search_inline_filtering_requests_count",
            "search_hnsw_add_exceptions_count",
            "search_hnsw_remove_exceptions_count",
            "search_hnsw_modify_exceptions_count",
            "search_hnsw_search_exceptions_count",
            "search_hnsw_create_exceptions_count",
            "search_string_interning_store_size",
            "search_vector_registry_entry_cnt",
            "search_vector_registry_pending_unshare_cnt",
            "search_vector_registry_shared_externally_cnt",
            "search_vector_registry_shared_externally_errors",
            "search_vector_registry_sharing_active",
            "search_vector_registry_dedup_cnt",
            "search_number_of_attributes",
            "search_number_of_indexes",
            "search_total_indexed_documents",
            "search_total_active_write_threads",
            "search_used_memory_bytes",
            "search_index_reclaimable_memory"
        ]

        string_fields = [
            "search_background_indexing_status"
        ]

        bytes_fields = [
            "search_used_memory_human"
        ]
        
        double_fields = [
            "search_used_read_cpu",
            "search_used_write_cpu"
        ]

        for field in integer_fields:
            assert field in info_data
            print (info_data)
            integer = int(info_data.get(field))
        
        for field in double_fields:
            assert field in info_data
            print (info_data)
            double = float(info_data.get(field))
                          
        for field in string_fields:
            assert field in info_data
            string = info_data[field]
            assert isinstance(string, str)

        for field in bytes_fields:
            assert field in info_data
            bytes_value = info_data[field]
            assert (isinstance(bytes_value, str) and bytes_value.endswith("iB")) or  \
                   (((os.environ.get('SAN_BUILD'), 'no') != 'no') and bytes_value == 0)

    def test_deprecated_vector_externing_fields_report_zero(self):
        # Removed in 1.3.0 with the VectorRegistry; kept for compatibility
        # with 1.2.x INFO consumers. They always report 0.
        client: Valkey = self.server.get_new_client()
        info_data = client.info("SEARCH")
        for field in [
            "search_vector_externing_entry_count",
            "search_vector_externing_hash_extern_errors",
            "search_vector_externing_generated_value_cnt",
            "search_vector_externing_num_lru_entries",
            "search_vector_externing_lru_promote_cnt",
            "search_vector_externing_deferred_entry_cnt",
        ]:
            assert field in info_data, f"{field} missing from INFO SEARCH"
            assert int(info_data[field]) == 0

    def test_user_indexed_memory_tracks_each_key(self):
        client: Valkey = self.server.get_new_client()
        index = Index("idx", [Tag("color"), Tag("size")], prefixes=["doc:"])
        # Backfill re-reads live keys, so finish it before mutating them.
        index.create(client, wait_for_backfill=True)

        def check(num_docs: int, color: int, size: int):
            info = FTInfoParser(client.execute_command("FT.INFO", "idx", "LOCAL"))
            assert info.num_docs == num_docs
            assert {
                a["attribute"]: a["user_indexed_memory"] for a in info.attributes
            } == {"color": color, "size": size}

        # The totals count the bytes of the stored field values. All lengths
        # differ, so a contribution charged to the wrong key or field shows up.
        check(0, color=0, size=0)
        client.hset("doc:1", mapping={"color": "red", "size": "small"})
        check(1, color=3, size=5)
        client.hset("doc:2", mapping={"color": "magenta", "size": "extra-large"})
        check(2, color=3 + 7, size=5 + 11)

        # Replace a value with a longer one, then with a shorter one.
        client.hset("doc:1", "color", "dark-green")
        check(2, color=10 + 7, size=5 + 11)
        client.hset("doc:1", "color", "blue")
        check(2, color=4 + 7, size=5 + 11)

        # Remove a field. doc:1 stays indexed through its other field.
        client.hdel("doc:1", "color")
        check(2, color=7, size=5 + 11)

        # Delete a key.
        client.delete("doc:2")
        check(1, color=0, size=5)
        client.delete("doc:1")
        check(0, color=0, size=0)


class TestDeprecatedVectorExterningHidden(ValkeySearchTestCaseDebugMode):
    def test_deprecated_vector_externing_fields_hidden_in_2_0(self):
        # Debug mode lets emulate-release go above the module version.
        client: Valkey = self.server.get_new_client()
        fields = [
            "search_vector_externing_entry_count",
            "search_vector_externing_hash_extern_errors",
            "search_vector_externing_generated_value_cnt",
            "search_vector_externing_num_lru_entries",
            "search_vector_externing_lru_promote_cnt",
            "search_vector_externing_deferred_entry_cnt",
        ]
        assert client.execute_command("CONFIG SET search.emulate-release 1.3.0") == b"OK"
        info_data = client.info("SEARCH")
        for field in fields:
            assert field in info_data
        assert client.execute_command("CONFIG SET search.emulate-release 2.0.0") == b"OK"
        info_data = client.info("SEARCH")
        for field in fields:
            assert field not in info_data, f"{field} should be hidden"


class TestAppMetrics(ValkeySearchTestCaseDebugMode):
    """
    Test presence of all expected APP metrics.
    """
    def test_app_metrics_presence(self):
        client: Valkey = self.server.get_new_client()
        # Get actual metrics from server using FT._DEBUG command
        actual_metrics = client.execute_command("FT._DEBUG", "LIST_METRICS", "APP", "NAMES_ONLY")
        # Convert bytes to strings for comparison
        actual_metrics_set = set(
            m.decode('utf-8') if isinstance(m, bytes) else m 
            for m in actual_metrics
        )
        # Expected baseline: 71 APP metrics as of current implementation
        # This list should be updated intentionally when metrics are added/removed
        expected_metrics = {
            # label=count list of legacy compatibility branches taken while
            # search.emulate-release is below their fix version. See
            # COMPATIBILITY.md.
            "compatibility_usage",
            "coordinator_bytes_in",
            "coordinator_bytes_out",
            "coordinator_client_get_global_metadata_failure_count",
            "coordinator_client_get_global_metadata_failure_latency_usec",
            "coordinator_client_get_global_metadata_success_count",
            "coordinator_client_get_global_metadata_success_latency_usec",
            "coordinator_client_search_index_partition_failure_count",
            "coordinator_client_search_index_partition_failure_latency_usec",
            "coordinator_client_search_index_partition_success_count",
            "coordinator_client_search_index_partition_success_latency_usec",
            "coordinator_server_get_global_metadata_failure_count",
            "coordinator_server_get_global_metadata_failure_latency_usec",
            "coordinator_server_get_global_metadata_success_count",
            "coordinator_server_get_global_metadata_success_latency_usec",
            "coordinator_server_listening_port",
            "coordinator_server_search_index_partition_failure_count",
            "coordinator_server_search_index_partition_failure_latency_usec",
            "coordinator_server_search_index_partition_success_count",
            "coordinator_server_search_index_partition_cpu_time_usec",
            "coordinator_server_search_index_partition_success_latency_usec",
            "coordinator_threads_cpu_time_sec",
            "hnsw_add_exceptions_count",
            "hnsw_create_exceptions_count",
            "hnsw_modify_exceptions_count",
            "hnsw_remove_exceptions_count",
            "hnsw_search_exceptions_count",
            "number_of_attributes",
            "number_of_indexes",
            "num_cursors",
            "total_active_write_threads",
            "total_indexed_documents",
            "background_indexing_status",
            "flat_vector_index_search_latency_usec",
            "hnsw_vector_index_search_latency_usec",
            "index_reclaimable_memory",
            "used_memory_bytes",
            "used_memory_human",
            "failure_requests_count",
            "hybrid_requests_count",
            "inline_filtering_requests_count",
            "nonvector_requests_count",
            "prefiltering_requests_count",
            "result_record_dropped_count",
            "successful_requests_count",
            "vector_requests_count",
            "vector_range_results_fetched_limited_count",
            "rdb_load_failure_cnt",
            "rdb_load_success_cnt",
            "rdb_save_failure_cnt",
            "rdb_save_success_cnt",
            "string_interning_store_size",
            "query_queue_size",
            "reader_resumed_cnt",
            "used_read_cpu",
            "used_write_cpu",
            "worker_pool_suspend_cnt",
            "writer_queue_size",
            "writer_resumed_cnt",
            "writer_suspension_expired_cnt",
            "vector_registry_dedup_cnt",
            "vector_registry_entry_cnt",
            "vector_registry_pending_unshare_cnt",
            "vector_registry_shared_externally_cnt",
            "vector_registry_shared_externally_errors",
            "vector_registry_sharing_active",
            # Deprecated in 1.3.0, always 0. Kept for 1.2.x compatibility.
            "vector_externing_deferred_entry_cnt",
            "vector_externing_entry_count",
            "vector_externing_generated_value_cnt",
            "vector_externing_hash_extern_errors",
            "vector_externing_lru_promote_cnt",
            "vector_externing_num_lru_entries",
        }
        # Verify no metrics are missing
        missing = expected_metrics - actual_metrics_set
        assert not missing, (
            f"Missing APP metrics (were they removed?): {sorted(missing)}\n"
            f"This indicates a potential breaking change. If intentional, update the baseline."
        )
        # Verify no unexpected new metrics
        unexpected = actual_metrics_set - expected_metrics
        assert not unexpected, (
            f"Unexpected new APP metrics: {sorted(unexpected)}\n"
            f"New metrics were added. Please update the expected_metrics baseline in this test."
        )
        # Verify the exact count matches
        assert len(actual_metrics_set) == len(expected_metrics), (
            f"Metric count mismatch: expected {len(expected_metrics)}, got {len(actual_metrics_set)}"
        )

class TestClusterInfo(ValkeySearchClusterTestCase):
    
    @pytest.mark.skipif(platform.system() == "Darwin", reason="Skip on macOS")
    def test_coordinator_cpu_metric(self):
        client = self.new_cluster_client()
        info_data = client.info("SEARCH")
        assert "search_coordinator_threads_cpu_time_sec" in info_data
        # Sanity check - no activity yet
        assert float(info_data["search_coordinator_threads_cpu_time_sec"]) == 0.0

        # Create index with data
        index = Index("hnsw", [Vector("v", 3, type="HNSW", m=2, efc=1)])
        index.create(client)
        index.load_data(client, 10000)

        # Run search queries until metric increases
        i = 0
        max_batches = 1000
        for batch in range(max_batches):
            for _ in range(1000):
                query_vector = struct.pack('<3f', i, i+1, i+2)
                client.execute_command(
                    "FT.SEARCH", "hnsw", "*=>[KNN 5 @v $query_vector]", "PARAMS", "2", "query_vector", query_vector
                )
                i += 1
            
            info_data = client.info("SEARCH")
            if float(info_data["search_coordinator_threads_cpu_time_sec"]) > 0.0:
                break
        else:
            pytest.fail(f"CPU metric remained 0 after {max_batches * 1000} queries")