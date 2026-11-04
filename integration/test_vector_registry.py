import os
import struct
import pytest
from valkey import Valkey
from valkey_search_test_case import ValkeySearchTestCaseDebugMode, LOGS_DIR
from valkeytestframework.conftest import resource_port_tracker
from indexes import Index, Vector, KeyDataType, float_to_bytes
from util import waiters


def _get_vmsdk_info(client: Valkey) -> dict[str, str]:
    raw_info = client.execute_command("FT._DEBUG", "SHOW_INFO")
    info_data = {}
    for entry in raw_info:
        key = entry[3].decode('utf-8') if isinstance(entry[3], bytes) else entry[3]
        val = entry[5] if len(entry) > 5 else 0
        if isinstance(val, bytes):
            val = val.decode('utf-8')
        info_data[key] = str(val)
        if "." in key:
            info_data[key.split(".", 1)[1]] = str(val)
    return info_data



def _get_active_allocations(client: Valkey, index_name: str = None, attr_name: str = "vec") -> int:
    info = _get_vmsdk_info(client)
    return int(info.get("vector_registry_active_allocations", 0))


def _get_chunk_count(client: Valkey) -> int:
    info = _get_vmsdk_info(client)
    return int(info.get("vector_registry_chunk_count", 0))

def _get_vector_registry_stats(client: Valkey) -> dict[str, int]:
    raw_stats = client.execute_command("FT._DEBUG", "VECTOR_SHARING_STATS")
    stats_data = {}
    for i in range(0, len(raw_stats), 2):
        key = raw_stats[i].decode('utf-8') if isinstance(raw_stats[i], bytes) else raw_stats[i]
        val = raw_stats[i+1]
        stats_data[key] = int(val)
    return stats_data


class TestVectorRegistrySharingOn(ValkeySearchTestCaseDebugMode):
    """
    Integration tests for Vector Registry with memory sharing enabled (default).
    Tests requirements #1 (HNSW) and #2 (FLAT).
    """

    def get_config_file_lines(self, testdir, port):
        lines = super().get_config_file_lines(testdir, port)
        lines.append("hash-max-listpack-entries 0")
        new_lines = []
        for line in lines:
            if line.startswith("loadmodule") and os.getenv("MODULE_PATH") in line:
                line += " --enable-vector-sharing yes --info-developer-visible yes"
            new_lines.append(line)
        return new_lines

    def _run_sharing_test(self, index_type: str, index_name: str):
        """
        Helper method to test index creation, vector ingestion, registry stats,
        HGET verification, index drop, and post-drop HGET verification.
        """
        client: Valkey = self.server.get_new_client()
        dim = 16
        num_vectors = 10

        vector_index = Index(
            index_name,
            [Vector("vec", dim, type=index_type, distance="L2")],
            prefixes=["doc:"],
            type=KeyDataType.HASH,
        )
        vector_index.create(client)

        initial_info = _get_vmsdk_info(client)
        
        sharing_active = int(initial_info["vector_registry_sharing_active"])
        if not sharing_active:
            pytest.skip("Vector memory sharing is not active/supported on this Valkey server version.")
            
        initial_shared = int(initial_info["vector_registry_shared_externally_cnt"])

        # 1. Ingest 10 vectors by issuing hset command
        expected_vectors = {}
        for i in range(num_vectors):
            key = f"doc:{i}"
            vec_data = [float(i + j) for j in range(dim)]
            vec_bytes = float_to_bytes(vec_data)
            expected_vectors[key] = vec_bytes
            client.hset(key, mapping={"vec": vec_bytes})

        # 2. Ensure that the vector registry indicates these vectors were shared with the engine
        info_data = _get_vmsdk_info(client)
        shared_cnt = int(info_data["vector_registry_shared_externally_cnt"]) - initial_shared
        entry_cnt = int(info_data["vector_registry_entry_cnt"])

        assert shared_cnt == num_vectors, f"Expected {num_vectors} shared vectors, got {shared_cnt}"
        assert entry_cnt == num_vectors, f"Expected entry count {num_vectors}, got {entry_cnt}"

        # 3. Using hget command, ensure received replies match expected vectors
        for key, expected_bytes in expected_vectors.items():
            got_bytes = client.hget(key, "vec")
            assert got_bytes == expected_bytes, f"HGET returned unexpected value for key {key}"

        # 4. Drop the index
        vector_index.drop(client)

        waiters.wait_for_equal(
            lambda: int(_get_vmsdk_info(client)["vector_registry_entry_cnt"]),
            0,
        )
        waiters.wait_for_equal(
            lambda: int(_get_vmsdk_info(client)["vector_registry_pending_unshare_cnt"]),
            0,
        )
        assert _get_active_allocations(client) == 0
        assert _get_chunk_count(client) == 0

        # 5. Reverify that issuing hget still returns expected values
        for key, expected_bytes in expected_vectors.items():
            got_bytes = client.hget(key, "vec")
            assert got_bytes == expected_bytes, f"HGET post-drop returned unexpected value for key {key}"

    def test_vector_registry_hnsw_sharing_on(self):
        """Test #1: HNSW vector index with memory sharing enabled."""
        self._run_sharing_test("HNSW", "hnsw_registry_idx")

    def test_vector_registry_flat_sharing_on(self):
        """Test #2: FLAT vector index with memory sharing enabled."""
        self._run_sharing_test("FLAT", "flat_registry_idx")

    def test_vector_registry_advanced_coverage(self):
        """
        Enhance coverage using FT._DEBUG VECTOR_SHARING_STATS.
        Tests overwrites, same vs different vectors, lookup hits/misses, and lifecycle.
        """
        client: Valkey = self.server.get_new_client()
        initial_info = _get_vmsdk_info(client)
        if not int(initial_info["vector_registry_sharing_active"]):
            pytest.skip("Vector memory sharing is not active/supported on this Valkey server version.")
            
        dim = 8
        index_name = "adv_registry_idx"

        vector_index = Index(
            index_name,
            [Vector("vec", dim, type="HNSW", distance="L2")],
            prefixes=["doc:"],
            type=KeyDataType.HASH,
        )
        # Finish the initial scan before writes so backfill cannot add dedup hits.
        vector_index.create(client, wait_for_backfill=True)

        # 1. Initial stats should be 0
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert _get_active_allocations(client, index_name) == 0
        assert stats["hash_sharing_errors"] == 0
        assert stats["hash_sharing_hits"] == 0

        # 2. Ingest a vector and verify increments
        key1 = "doc:1"
        vec_data1 = [1.0] * dim
        vec_bytes1 = float_to_bytes(vec_data1)
        client.hset(key1, mapping={"vec": vec_bytes1})

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 1
        assert stats["hash_sharing_hits"] == 1

        # 3. Update document with the EXACT SAME vector
        client.hset(key1, mapping={"vec": vec_bytes1})

        # Since HSET overwrites the reference with a raw string,
        # DedupOrConstruct reuses the VectorRecord and re-shares it with Valkey (hash_sharing_hits becomes 2).
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 1
        assert stats["hash_sharing_hits"] == 2
        info = _get_vmsdk_info(client)
        assert int(info["vector_registry_dedup_cnt"]) == 1

        # 4. Update document with a DIFFERENT vector
        vec_data2 = [3.0] * dim
        vec_bytes2 = float_to_bytes(vec_data2)
        client.hset(key1, mapping={"vec": vec_bytes2})

        # DedupOrConstruct sees the content differs, replaces it, and shares it (hash_sharing_hits becomes 3).
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 1
        assert stats["hash_sharing_hits"] == 3

        # 5. Delete the document and verify drop in entry count
        client.delete(key1)
        waiters.wait_for_equal(
            lambda: vector_index.info(client).num_docs,
            0,
        )
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert stats["pending_unshare_cnt"] == 0

    @pytest.mark.parametrize("data_type", [KeyDataType.HASH, KeyDataType.JSON])
    @pytest.mark.parametrize("index_type,distance_metric", [
        ("HNSW", "L2"),
        ("HNSW", "COSINE"),
        ("FLAT", "L2"),
        ("FLAT", "COSINE"),
    ])
    def test_vector_registry_deletion_coverage(self, data_type: KeyDataType, index_type: str, distance_metric: str):
        """
        Verify that document deletion correctly erases the registry entry for both index types,
        both distance metrics, and both HASH and JSON data types. By starting from 0 and asserting
        the count drops to 0, we mathematically guarantee that the specific key was the one erased.
        """
        client: Valkey = self.server.get_new_client()
        dim = 8
        data_type_str = "hash" if data_type == KeyDataType.HASH else "json"
        index_name = f"del_cov_{data_type_str}_{index_type}_{distance_metric}"

        vector_index = Index(
            index_name,
            [Vector("vec", dim, type=index_type, distance=distance_metric)],
            prefixes=["doc:"],
            type=data_type,
        )
        vector_index.create(client)

        # 1. Initial stats should be 0
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert _get_active_allocations(client, index_name) == 0

        # 2. Ingest a vector and verify increments
        key1 = "doc:1"
        vec_data1 = [1.0] * dim
        if data_type == KeyDataType.HASH:
            vec_bytes1 = float_to_bytes(vec_data1)
            client.hset(key1, mapping={"vec": vec_bytes1})
        else:
            client.execute_command("JSON.SET", key1, "$", f'{{"vec":{vec_data1}}}')

        waiters.wait_for_equal(
            lambda: vector_index.info(client).num_docs,
            1,
        )

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 1

        # 3. Delete the document and verify drop to 0
        client.delete(key1)

        waiters.wait_for_equal(
            lambda: vector_index.info(client).num_docs,
            0,
        )

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert stats["pending_unshare_cnt"] == 0

    @pytest.mark.parametrize("data_type", [KeyDataType.HASH, KeyDataType.JSON])
    @pytest.mark.parametrize("index_type,distance_metric", [
        ("HNSW", "L2"),
        ("HNSW", "COSINE"),
        ("FLAT", "L2"),
        ("FLAT", "COSINE"),
    ])
    def test_vector_registry_missing_field_coverage(self, data_type: KeyDataType, index_type: str, distance_metric: str):
        """
        Verify that removing the vector field (HDEL for HASH, JSON.DEL for JSON) or updating
        the record without the vector field removes the entry from the vector registry by
        verifying that the entry count drops to 0.
        """
        client: Valkey = self.server.get_new_client()
        dim = 8
        data_type_str = "hash" if data_type == KeyDataType.HASH else "json"
        index_name = f"missing_cov_{data_type_str}_{index_type}_{distance_metric}"

        vector_index = Index(
            index_name,
            [Vector("vec", dim, type=index_type, distance=distance_metric)],
            prefixes=["doc:"],
            type=data_type,
        )
        vector_index.create(client)

        # 1. Initial stats should be 0
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert _get_active_allocations(client, index_name) == 0

        # 2. Ingest a vector along with another field
        key1 = "doc:1"
        vec_data1 = [1.0] * dim
        if data_type == KeyDataType.HASH:
            vec_bytes1 = float_to_bytes(vec_data1)
            client.hset(key1, mapping={"vec": vec_bytes1, "other": "val"})
        else:
            client.execute_command("JSON.SET", key1, "$", f'{{"vec":{vec_data1},"other":"val"}}')

        waiters.wait_for_equal(
            lambda: vector_index.info(client).num_docs,
            1,
        )

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 1

        # 3. Remove the vector field while keeping the document alive. A hash
        # field that is not visible may be logically expired and still hold
        # the shared bytes, so the registry keeps a hash entry until the key
        # is deleted.
        if data_type == KeyDataType.HASH:
            client.hdel(key1, "vec")
            waiters.wait_for_equal(
                lambda: client.execute_command(
                    "FT.SEARCH", index_name, "*=>[KNN 1 @vec $q]",
                    "PARAMS", "2", "q", vec_bytes1, "DIALECT", "2",
                )[0],
                0,
            )
            assert _get_vector_registry_stats(client)["entry_cnt"] == 1
            client.delete(key1)
        else:
            client.execute_command("JSON.DEL", key1, "$.vec")

        waiters.wait_for_equal(
            lambda: _get_vector_registry_stats(client)["entry_cnt"],
            0,
        )

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert stats["pending_unshare_cnt"] == 0

    @pytest.mark.parametrize("data_type", [KeyDataType.HASH, KeyDataType.JSON])
    @pytest.mark.parametrize("index_type,distance_metric", [
        ("HNSW", "L2"),
        ("HNSW", "COSINE"),
        ("FLAT", "L2"),
        ("FLAT", "COSINE"),
    ])
    def test_vector_registry_drop_index_coverage(self, data_type: KeyDataType, index_type: str, distance_metric: str):
        """
        Verify that dropping an index erases all its tracked entries from the vector registry,
        while leaving the underlying hash/json keys alive with valid values.
        """
        client: Valkey = self.server.get_new_client()
        dim = 8
        data_type_str = "hash" if data_type == KeyDataType.HASH else "json"
        index_name = f"drop_cov_{data_type_str}_{index_type}_{distance_metric}"

        vector_index = Index(
            index_name,
            [Vector("vec", dim, type=index_type, distance=distance_metric)],
            prefixes=["doc:"],
            type=data_type,
        )
        vector_index.create(client)

        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == 0
        assert _get_active_allocations(client, index_name) == 0

        num_docs = 5
        raw_vectors = {}
        for i in range(num_docs):
            key = f"doc:{i}"
            vec_data = [float(i + j) for j in range(dim)]
            if data_type == KeyDataType.HASH:
                vec_bytes = float_to_bytes(vec_data)
                raw_vectors[key] = vec_bytes
                client.hset(key, mapping={"vec": vec_bytes})
            else:
                raw_vectors[key] = vec_data
                client.execute_command("JSON.SET", key, "$", f'{{"vec":{vec_data}}}')

        waiters.wait_for_equal(
            lambda: vector_index.info(client).num_docs,
            num_docs,
        )
        stats = _get_vector_registry_stats(client)
        assert stats["entry_cnt"] == num_docs

        # Drop the index and verify entry count and pending unshares drop to 0
        vector_index.drop(client)
        waiters.wait_for_equal(
            lambda: _get_vector_registry_stats(client)["entry_cnt"],
            0,
        )
        waiters.wait_for_equal(
            lambda: _get_vector_registry_stats(client)["pending_unshare_cnt"],
            0,
        )
        assert _get_active_allocations(client) == 0
        assert _get_chunk_count(client) == 0

        # Reverify that the documents still exist and have valid values
        for key, expected_val in raw_vectors.items():
            if data_type == KeyDataType.HASH:
                assert client.hget(key, "vec") == expected_val
            else:
                res = client.execute_command("JSON.GET", key, "$.vec")
                assert res is not None

    def test_hash_sharing_errors_coverage(self):
        """
        Trigger non-zero hash_sharing_errors by forcing ValkeyModule_HashSetStringRef to fail
        using a Controlled Variable via FT._DEBUG.
        """
        client: Valkey = self.server.get_new_client()
        initial_info = _get_vmsdk_info(client)
        if not int(initial_info["vector_registry_sharing_active"]):
            pytest.skip("Vector memory sharing is not active/supported on this Valkey server version.")
            
        dim = 8
        vector_index = Index(
            "err_cov_idx",
            [Vector("vec", dim, type="HNSW", distance="L2")],
            prefixes=["doc:"],
            type=KeyDataType.HASH,
        )
        vector_index.create(client)

        try:
            # Enable the forced error injection
            assert client.execute_command("FT._DEBUG CONTROLLED_VARIABLE SET ForceHashSharingError 1") == b"OK"

            key1 = "doc:1"
            vec_data1 = [1.0] * dim
            vec_bytes1 = float_to_bytes(vec_data1)
            client.hset(key1, mapping={"vec": vec_bytes1})

            waiters.wait_for_equal(
                lambda: vector_index.info(client).num_docs,
                1,
            )

            stats = _get_vector_registry_stats(client)
            assert stats["hash_sharing_errors"] > 0, f"Expected > 0 errors, got {stats['hash_sharing_errors']}"

        finally:
            # Ensure we reset the control variable even if asserts fail
            client.execute_command("FT._DEBUG CONTROLLED_VARIABLE SET ForceHashSharingError 0")

class TestVectorFieldTypeConflict(ValkeySearchTestCaseDebugMode):
    """A HASH field may not be indexed as two different vector data types.

    The bytes in a hash field are interpreted according to the index's declared
    TYPE, and the 16 bits of a FLOAT16 element and of a BFLOAT16 element are
    unrelated values. Two indexes reading the same field at different types
    cannot both be right, so FT.CREATE rejects the second one when their key
    prefixes overlap.
    """

    def _create(self, client: Valkey, name: str, prefix, field: str,
                vtype: str, dim: int = 3) -> str:
        args = ["FT.CREATE", name, "ON", "HASH"]
        if prefix is not None:
            args += ["PREFIX", "1", prefix]
        args += ["SCHEMA", field, "VECTOR", "FLAT", "6", "DIM", str(dim),
                 "TYPE", vtype, "DISTANCE_METRIC", "L2"]
        try:
            client.execute_command(*args)
            return ""
        except Exception as e:  # noqa: BLE001 - surfacing the server message
            return str(e)

    @pytest.mark.parametrize(
        "prefix_a,prefix_b",
        [
            ("k:", "k:"),        # identical prefixes
            ("doc:", "doc:x"),   # one nested inside the other
            ("p:", None),        # no PREFIX means every key
        ],
        # Explicit ids: the default ones embed the key prefixes, and a colon in
        # a test name reaches the per-test log directory, which the CI artifact
        # upload rejects.
        ids=["identical_prefixes", "nested_prefixes", "no_prefix"],
    )
    def test_conflicting_types_rejected(self, prefix_a, prefix_b):
        client: Valkey = self.server.get_new_client()
        assert self._create(client, "first", prefix_a, "v", "FLOAT16") == ""
        err = self._create(client, "second", prefix_b, "v", "BFLOAT16")
        assert err, "second index should have been rejected"
        assert "FLOAT16" in err and "first" in err, (
            f"error should name the conflicting type and index: {err}"
        )
        # The rejected schema must not have been partially created.
        names = client.execute_command("FT._LIST")
        assert b"second" not in names, f"rejected index was still created: {names}"

    @pytest.mark.parametrize(
        "type_a,type_b",
        [
            ("FLOAT32", "FLOAT64"),
            ("FLOAT64", "FLOAT32"),
            ("FLOAT64", "FLOAT16"),
            ("BFLOAT16", "FLOAT64"),
        ],
    )
    def test_float64_conflicting_types_rejected(self, type_a, type_b):
        """FLOAT64 records carry a wider header than the other types, so a
        shared field must never be deduplicated across FLOAT64 and another
        type."""
        client: Valkey = self.server.get_new_client()
        assert self._create(client, "first", "k:", "v", type_a) == ""
        err = self._create(client, "second", "k:", "v", type_b)
        assert err, "second index should have been rejected"
        assert type_a in err and "first" in err, (
            f"error should name the conflicting type and index: {err}"
        )
        names = client.execute_command("FT._LIST")
        assert b"second" not in names, f"rejected index was still created: {names}"

    @pytest.mark.parametrize(
        "desc,prefix_a,field_a,type_a,prefix_b,field_b,type_b",
        [
            # Same type is fine -- e.g. an HNSW and a FLAT index over one field.
            ("same type", "q:", "v", "FLOAT16", "q:", "v", "FLOAT16"),
            ("same type FLOAT64", "u:", "v", "FLOAT64", "u:", "v", "FLOAT64"),
            # Different fields never conflict.
            ("different fields", "r:", "v1", "FLOAT16", "r:", "v2", "BFLOAT16"),
            # Disjoint prefixes can never share a key.
            ("disjoint prefixes", "s:", "v", "FLOAT16", "t:", "v", "BFLOAT16"),
        ],
        ids=["same_type", "same_type_float64", "different_fields",
             "disjoint_prefixes"],
    )
    def test_non_conflicting_combinations_allowed(
        self, desc, prefix_a, field_a, type_a, prefix_b, field_b, type_b
    ):
        client: Valkey = self.server.get_new_client()
        assert self._create(client, "one", prefix_a, field_a, type_a) == ""
        err = self._create(client, "two", prefix_b, field_b, type_b)
        assert err == "", f"{desc} should be allowed but was rejected: {err}"

    def _create_two_vector_fields(self, client: Valkey, name: str,
                                  type_a: str, type_b: str) -> str:
        """One FT.CREATE declaring the identifier `v` twice, under two aliases.

        The aliases differ so nothing else rejects the command first; the
        identifier -- the actual hash field name -- is the same in both.
        """
        args = ["FT.CREATE", name, "ON", "HASH", "PREFIX", "1", "k:", "SCHEMA",
                "v", "AS", "v_a", "VECTOR", "FLAT", "6", "DIM", "3",
                "TYPE", type_a, "DISTANCE_METRIC", "L2",
                "v", "AS", "v_b", "VECTOR", "FLAT", "6", "DIM", "3",
                "TYPE", type_b, "DISTANCE_METRIC", "L2"]
        try:
            client.execute_command(*args)
            return ""
        except Exception as e:  # noqa: BLE001 - surfacing the server message
            return str(e)

    def test_self_conflicting_schema_rejected(self):
        """A single schema may not declare one field at two vector types.

        The cross-index check is not enough: one FT.CREATE can name the same
        hash field twice under different aliases, which reaches the same
        impossible state -- one field, two incompatible interpretations -- but
        never involves a second index.
        """
        client: Valkey = self.server.get_new_client()
        err = self._create_two_vector_fields(client, "selfconflict",
                                             "FLOAT16", "BFLOAT16")
        assert err, "schema declaring `v` as both FLOAT16 and BFLOAT16 " \
                    "should have been rejected"
        assert "FLOAT16" in err and "v" in err, (
            f"error should name the field and the conflicting type: {err}"
        )
        names = client.execute_command("FT._LIST")
        assert b"selfconflict" not in names, (
            f"rejected index was still created: {names}"
        )

    def test_self_conflicting_float64_schema_rejected(self):
        client: Valkey = self.server.get_new_client()
        err = self._create_two_vector_fields(client, "selfconflict",
                                             "FLOAT32", "FLOAT64")
        assert err, "schema declaring `v` as both FLOAT32 and FLOAT64 " \
                    "should have been rejected"
        assert "FLOAT32" in err and "FLOAT64" in err, (
            f"error should name both conflicting types: {err}"
        )
        names = client.execute_command("FT._LIST")
        assert b"selfconflict" not in names, (
            f"rejected index was still created: {names}"
        )

    def test_self_consistent_schema_allowed(self):
        """The same field twice at the *same* type stays legal.

        Guards the fix against over-rejecting: two aliases over one field is
        only a problem when the declared types disagree.
        """
        client: Valkey = self.server.get_new_client()
        err = self._create_two_vector_fields(client, "selfconsistent",
                                             "FLOAT16", "FLOAT16")
        assert err == "", f"same-type duplicate should be allowed: {err}"


class TestVectorRegistryMemoryDelta(ValkeySearchTestCaseDebugMode):
    """
    Integration tests comparing Valkey memory consumption when vector memory sharing is OFF vs ON.
    Tests requirements #3 (HNSW) and #4 (FLAT).
    """

    def get_config_file_lines(self, testdir, port) -> list[str]:
        sharing_flag = "yes" if getattr(self, "_sharing_enabled", True) else "no"
        return [
            "enable-debug-command yes",
            "hash-max-listpack-entries 0",
            f"loadmodule {os.getenv('JSON_MODULE_PATH')}",
            f"dir {testdir}",
            f"loadmodule {os.getenv('MODULE_PATH')} --debug-mode yes --info-developer-visible yes --enable-vector-sharing {sharing_flag}",
        ]

    def _start_server_with_sharing(self, sharing_enabled: bool, test_suffix: str) -> tuple[object, Valkey]:
        """Helper to launch a server instance with explicit vector sharing configuration."""
        self._sharing_enabled = sharing_enabled
        server, client, _ = self.start_server(
            port=self.get_bind_port(),
            test_name=f"{self.test_name}_{test_suffix}",
            cluster_enabled=False,
            is_primary=True,
        )
        return server, client

    def _ingest_and_measure_memory(self, sharing_enabled: bool, index_type: str, index_name: str) -> tuple[int, int, int]:
        """
        Starts a fresh server with specified vector sharing setting, ingests 100 vectors
        of dimension 762, and returns (shared_externally_cnt, entry_cnt, used_memory).
        """
        sharing_str = "on" if sharing_enabled else "off"
        server, client = self._start_server_with_sharing(sharing_enabled, f"{index_type.lower()}_{sharing_str}")

        try:
            dim = 762
            num_vectors = 100

            vector_index = Index(
                index_name,
                [Vector("vec", dim, type=index_type, distance="L2")],
                prefixes=["doc:"],
                type=KeyDataType.HASH,
            )
            vector_index.create(client)

            initial_mem = int(client.info("memory")["used_memory"])
            initial_info = _get_vmsdk_info(client)
            initial_shared = int(initial_info["vector_registry_shared_externally_cnt"])

            for i in range(num_vectors):
                key = f"doc:{i}"
                vec_data = [float(i + j) for j in range(dim)]
                vec_bytes = float_to_bytes(vec_data)
                client.hset(key, mapping={"vec": vec_bytes})

            waiters.wait_for_equal(
                lambda: vector_index.info(client).num_docs,
                num_vectors,
            )

            info_data = _get_vmsdk_info(client)
            
            sharing_active = int(info_data["vector_registry_sharing_active"])
            if sharing_enabled and not sharing_active:
                pytest.skip("Vector memory sharing is not active/supported on this Valkey server version.")

            shared_cnt = int(info_data["vector_registry_shared_externally_cnt"]) - initial_shared
            entry_cnt = int(info_data["vector_registry_entry_cnt"])
            net_used_memory = int(client.info("memory")["used_memory"]) - initial_mem

            return shared_cnt, entry_cnt, net_used_memory
        finally:
            server.exit()

    def test_vector_registry_hnsw_memory_sharing(self):
        """
        Test #3: Create HNSW vector index with dimensions 762. Compare memory consumption
        when enable-vector-sharing is OFF vs ON. Delta must be >= 100 * 762 * sizeof(float).
        """
        dim = 762
        num_vectors = 100
        expected_raw_vector_bytes = num_vectors * dim * struct.calcsize("f")  # 100 * 762 * 4 = 304,800 bytes

        shared_off, entries_off, mem_off = self._ingest_and_measure_memory(
            sharing_enabled=False, index_type="HNSW", index_name="hnsw_mem_idx"
        )
        assert shared_off == 0, f"Expected 0 shared vectors when sharing is OFF, got {shared_off}"
        assert entries_off == num_vectors, f"Expected {num_vectors} tracked entries when sharing is OFF, got {entries_off}"

        shared_on, entries_on, mem_on = self._ingest_and_measure_memory(
            sharing_enabled=True, index_type="HNSW", index_name="hnsw_mem_idx"
        )
        assert shared_on == num_vectors, f"Expected {num_vectors} shared vectors when sharing is ON, got {shared_on}"
        assert entries_on == num_vectors, f"Expected {num_vectors} tracked entries when sharing is ON, got {entries_on}"

        memory_delta = mem_off - mem_on
        min_expected_bytes = int(expected_raw_vector_bytes * 0.80)
        assert memory_delta >= min_expected_bytes, (
            f"[HNSW] Memory delta between sharing OFF ({mem_off}) and ON ({mem_on}) was {memory_delta} bytes. "
            f"Expected at least {min_expected_bytes} bytes (80% of 100 * 762 * sizeof(float))."
        )

    def test_vector_registry_flat_memory_sharing(self):
        """
        Test #4: Create FLAT vector index with dimensions 762. Compare memory consumption
        when enable-vector-sharing is OFF vs ON. Delta must be >= 100 * 762 * sizeof(float).
        """
        dim = 762
        num_vectors = 100
        expected_raw_vector_bytes = num_vectors * dim * struct.calcsize("f")  # 100 * 762 * 4 = 304,800 bytes

        shared_off, entries_off, mem_off = self._ingest_and_measure_memory(
            sharing_enabled=False, index_type="FLAT", index_name="flat_mem_idx"
        )
        assert shared_off == 0, f"Expected 0 shared vectors when sharing is OFF, got {shared_off}"
        assert entries_off == num_vectors, f"Expected {num_vectors} tracked entries when sharing is OFF, got {entries_off}"

        shared_on, entries_on, mem_on = self._ingest_and_measure_memory(
            sharing_enabled=True, index_type="FLAT", index_name="flat_mem_idx"
        )
        assert shared_on == num_vectors, f"Expected {num_vectors} shared vectors when sharing is ON, got {shared_on}"
        assert entries_on == num_vectors, f"Expected {num_vectors} tracked entries when sharing is ON, got {entries_on}"

        memory_delta = mem_off - mem_on
        min_expected_bytes = int(expected_raw_vector_bytes * 0.80)
        assert memory_delta >= min_expected_bytes, (
            f"[FLAT] Memory delta between sharing OFF ({mem_off}) and ON ({mem_on}) was {memory_delta} bytes. "
            f"Expected at least {min_expected_bytes} bytes (80% of 100 * 762 * sizeof(float))."
        )
