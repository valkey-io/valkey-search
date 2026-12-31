import base64
from math import exp
import os
import tempfile
import time
import subprocess
import shutil
import socket
from valkey import ResponseError, Valkey
from valkey_search_test_case import ValkeySearchTestCaseDebugMode, ValkeySearchTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
from indexes import *
import pytest
import logging
from util import waiters
from utils import run_in_thread
import threading
from ft_info_parser import FTInfoParser
from typing import Any, List

index = Index("index", [Vector("v", 3, type="HNSW", m=2, efc=1), Numeric("n"), Tag("t")])
vector_only_index = Index("vector_only_index", [Vector("v", 3, type="HNSW", m=2, efc=1)])
non_vector_index = Index("non_vector_index", [Numeric("n"), Tag("t")])

NUM_VECTORS = 10

# Keys that are in all results
full_key_names = [index.keyname(i).encode() for i in range(NUM_VECTORS)]

def check_keys(received_keys, expected_keys):
    received_set = set(received_keys)
    expected_set = set(expected_keys)
    if received_set != expected_set:
        print("Result.keys ", received_set)
        print("expected.keys", expected_set)
        print("Difference(extra received): ", received_set - expected_set)
        print("Difference(extra expected): ", expected_set - received_set)
    assert received_set == expected_set

def do_search(client: Valkey.client, index: Index, query: str, extra: list[str] = []) -> dict[str, dict[str, str]]:
    cmd = ["ft.search", index.name, query, "limit", "0", "100"] + extra
    print("Cmd: ", cmd)
    res = client.execute_command(*cmd)[1:]
    result = dict()
    for i in range(0, len(res), 2):
        row = res[i+1]
        row_dict = dict()
        for j in range(0, len(row), 2):
            row_dict[row[j]] = row[j+1]
        result[res[i]] = row_dict
    print("Result is ", result)
    return result

def make_data(num_vectors=NUM_VECTORS):
    records = []
    for i in range(0, num_vectors):
        records += [index.make_data(i)]

    data = index.make_data(len(records))
    data["v"] = "0"
    records += [data]

    data = index.make_data(len(records))
    data["n"] = "fred"
    records += [data]

    data = index.make_data(len(records))
    data["t"] = ""
    records += [data]
    return records

KEY_COUNT = len(make_data())

def load_data(client: Valkey.client):
    records = make_data()
    for i in range(0, len(records)):
        index.write_data(client, i, records[i])
    return len(records)

def verify_data(client: Valkey.client, this_index: Index, expected_keys=None):
    '''
    Do query operations against each index to ensure that all keys are present
    '''
    if expected_keys is not None:
        if this_index.has_field("n"):
            res = do_search(client, this_index, "@n:[0 100]")
            check_keys(res.keys(), expected_keys)
        if this_index.has_field("t"):
            res = do_search(client, this_index, "@t:{Tag*}")
            check_keys(res.keys(), expected_keys)
        return

    if this_index.has_field("n"):
        res = do_search(client, this_index, "@n:[0 100]")
        check_keys(res.keys(), full_key_names + [index.keyname(NUM_VECTORS+0).encode(), index.keyname(NUM_VECTORS+2).encode()])
    if this_index.has_field("t"):
        res = do_search(client, this_index, "@t:{Tag*}")
        check_keys(res.keys(), full_key_names + [index.keyname(NUM_VECTORS+0).encode(), index.keyname(NUM_VECTORS+1).encode()])

def do_save_restore_test(test, index: Index, expected_writes: List[int], expected_reads: List[int]):
    index.create(test.client, True)
    key_count = load_data(test.client)
    verify_data(test.client, index)
    test.client.config_set("search.rdb-validate-on-write", "yes")
    test.client.execute_command("save")
    os.environ["SKIPLOGCLEAN"] = "1"
    test.client.execute_command("CONFIG SET search.info-developer-visible yes")
    i = test.client.info("search")
    print("Info after save: ", i)
    writes = [
        i["search_rdb_save_sections"],
        i["search_rdb_save_keys"],
        i["search_rdb_save_mutation_entries"],
     ]
    assert writes == expected_writes
    '''     
    if write_v2:
        assert writes == [5, key_count, 0]
    else:
        assert writes == [4, 0, 0]
    '''
    test.server.restart(remove_rdb=False)
    print(test.client.ping())
    waiters.wait_for_true(lambda: index.backfill_complete(test.client))
    verify_data(test.client, index)
    test.client.execute_command("CONFIG SET search.info-developer-visible yes")

    i = test.client.info("search")
    print("Info after load: ", i)
    reads = [
        i["search_rdb_load_sections"],
        i["search_rdb_load_sections_skipped"],
        i["search_rdb_load_keys"],
        i["search_rdb_load_mutation_entries"],
     ]
    assert reads == expected_reads
    '''
    if not write_v2:
        assert reads == [4, 0, 0, 0]
    elif read_v2:
        assert reads == [5, 0, key_count, 0]
    else:
        assert reads == [5, 1, 0, 0]
    
    '''

def wait_for_backfill_complete(client: Valkey, index_name: str):
    waiters.wait_for_true(
        lambda: FTInfoParser(client.execute_command("FT.INFO", index_name)).is_backfill_complete()
    )


def create_zero_length_vector_index(
    client: Valkey, index_name: str, index_type: str, extra_args: list[str]
):
    assert client.execute_command(
        "FT.CREATE",
        index_name,
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "",
        "SCHEMA",
        "v",
        "VECTOR",
        index_type,
        str(6 + len(extra_args)),
        "TYPE",
        "FLOAT32",
        "DIM",
        "3",
        "DISTANCE_METRIC",
        "L2",
        *extra_args,
    ) == b"OK"


def zero_length_vector_knn_search(client: Valkey, index_name: str, vector: bytes):
    return client.execute_command(
        "FT.SEARCH",
        index_name,
        "*=>[KNN 1 @v $BLOB]",
        "PARAMS",
        "2",
        "BLOB",
        vector,
        "NOCONTENT",
    )


class TestSaveRestore_v1_v1(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "no"
        args["search.rdb_read_v2"] = "no"
        return args
    @pytest.mark.parametrize("parameters", [
        [index, [5, 0, 0], [5, 0, 0, 0]],
        [vector_only_index, [3, 0, 0], [3, 0, 0, 0]],
        [non_vector_index, [2, 0, 0], [2, 0, 0, 0]],
        ])
    def test_saverestore_v1_v1(self, parameters):
        do_save_restore_test(self, parameters[0], parameters[1], parameters[2])


class TestSaveRestore_v1_v2(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "no"
        args["search.rdb_read_v2"] = "yes"
        return args

    @pytest.mark.parametrize("parameters", [
        [index, [5, 0, 0], [5, 0, 0, 0]],
        [vector_only_index, [3, 0, 0], [3, 0, 0, 0]],
        [non_vector_index, [2, 0, 0], [2, 0, 0, 0]],
        ])
    def test_saverestore_v1_v2(self, parameters):
        do_save_restore_test(self, parameters[0], parameters[1], parameters[2])


class TestSaveRestore_v2_v1(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "yes"
        args["search.rdb_read_v2"] = "no"
        return args

    @pytest.mark.parametrize("parameters", [
        [index, [6, KEY_COUNT, 0], [6, 1, 0, 0]],
        [vector_only_index, [4, KEY_COUNT, 0], [4, 1, 0, 0]],
        [non_vector_index, [3, KEY_COUNT, 0], [3, 1, 0, 0]],
        ])
    def test_saverestore_v2_v1(self, parameters):
        do_save_restore_test(self, parameters[0], parameters[1], parameters[2])


class TestSaveRestore_v2_v2(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "yes"
        args["search.rdb_read_v2"] = "yes"
        return args

    @pytest.mark.parametrize("parameters", [
        [index, [6, KEY_COUNT, 0], [6, 0, KEY_COUNT, 0]],
        [vector_only_index, [4, KEY_COUNT, 0], [4, 0, KEY_COUNT, 0]],
        [non_vector_index, [3, KEY_COUNT, 0], [3, 0, KEY_COUNT, 0]],
        ])
    def test_saverestore_v2_v2(self, parameters):
        do_save_restore_test(self, parameters[0], parameters[1], parameters[2])


class TestZeroLengthKeySaveRestore(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "yes"
        args["search.rdb_read_v2"] = "yes"
        return args

    def test_zero_length_hash_key_restore_v2(self):
        self.client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "",
            "SCHEMA", "content", "TEXT", "NOSTEM"
        )
        self.client.execute_command("HSET", "", "content", "persisttoken")
        wait_for_backfill_complete(self.client, "idx")

        result = self.client.execute_command("FT.SEARCH", "idx", "@content:persisttoken")
        assert result[0] == 1
        assert result[1] == b""

        self.client.execute_command("SAVE")
        self.server.restart(remove_rdb=False)
        wait_for_backfill_complete(self.client, "idx")

        result = self.client.execute_command("FT.SEARCH", "idx", "@content:persisttoken")
        assert result[0] == 1
        assert result[1] == b""

    @pytest.mark.parametrize(
        "index_type,extra_args",
        [
            ("HNSW", ["M", "2", "EF_CONSTRUCTION", "1"]),
            ("FLAT", []),
        ],
    )
    def test_zero_length_hash_key_vector_restore_v2(
        self, index_type: str, extra_args: list[str]
    ):
        query_vector = float_to_bytes([1.0, 2.0, 3.0])

        create_zero_length_vector_index(self.client, "idx", index_type, extra_args)
        self.client.hset("", mapping={"v": query_vector})
        wait_for_backfill_complete(self.client, "idx")

        result = zero_length_vector_knn_search(self.client, "idx", query_vector)
        assert result[0] == 1
        assert result[1] == b""

        self.client.execute_command("SAVE")
        self.server.restart(remove_rdb=False)
        wait_for_backfill_complete(self.client, "idx")

        result = zero_length_vector_knn_search(self.client, "idx", query_vector)
        assert result[0] == 1
        assert result[1] == b""


class TestFlatLabelsAfterLoad(ValkeySearchTestCaseDebugMode):
    """
    A key added to a FLAT index after an RDB load must not take the internal
    label of a loaded key. Otherwise the new vector replaces the loaded one,
    and deleting the new key crashes the next query or update that reads the
    loaded key's vector.
    """

    def search(self, query: str) -> dict[bytes, float]:
        res = self.client.execute_command(
            "FT.SEARCH", "idx", query, "RETURN", "1", "d",
            "PARAMS", "2", "B", float_to_bytes([1.0, 0.0]), "DIALECT", "2",
        )
        return {res[i]: float(res[i + 1][1]) for i in range(1, len(res), 2)}

    def index_idle(self) -> bool:
        info = FTInfoParser(self.client.execute_command("FT.INFO", "idx"))
        return info.is_backfill_complete() and info.mutation_queue_size == 0

    def wait_for_index_idle(self):
        waiters.wait_for_true(self.index_idle)

    @pytest.mark.parametrize(
        "query",
        [
            pytest.param(
                "@v:[VECTOR_RANGE 1000000 $B]=>{$yield_distance_as: d}",
                id="vector_range"),
            pytest.param("*=>[KNN 10 @v $B AS d]", id="knn"),
            pytest.param("(@t:{x})=>[KNN 10 @v $B AS d]", id="filtered_knn"),
        ],
    )
    def test_new_key_after_debug_reload(self, query):
        self.client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "k:",
            "SCHEMA", "t", "TAG",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2",
        )
        for i in range(4):
            self.client.hset(
                f"k:{i}", mapping={"v": float_to_bytes([float(i), 0.0]), "t": "x"})
        self.wait_for_index_idle()
        loaded = {b"k:0": 1.0, b"k:1": 0.0, b"k:2": 1.0, b"k:3": 4.0}
        assert self.search(query) == loaded

        self.client.execute_command("DEBUG", "RELOAD")
        self.wait_for_index_idle()
        assert self.search(query) == loaded

        self.client.hset(
            "k:new", mapping={"v": float_to_bytes([100.0, 100.0]), "t": "x"})
        self.wait_for_index_idle()
        assert self.search(query) == {**loaded, b"k:new": 19801.0}

        self.client.delete("k:new")
        self.wait_for_index_idle()
        assert self.search(query) == loaded

        # An update compares against the stored vector of the loaded key.
        self.client.hset("k:1", mapping={"v": float_to_bytes([1.0, 1.0])})
        self.wait_for_index_idle()
        assert self.search(query) == {**loaded, b"k:1": 1.0}


class TestLoadTrackedKeyMissingFromKeyspace(ValkeySearchTestCaseDebugMode):
    """
    An RDB's index section can track a key its keyspace section no longer
    holds: the key expired before the load, or its delete was still in the
    mutation queue at save time. The load must not crash, and the key must
    drop out of the index.
    """

    def info(self) -> FTInfoParser:
        return FTInfoParser(self.client.execute_command("FT.INFO", "idx"))

    def index_idle(self) -> bool:
        info = self.info()
        return info.is_backfill_complete() and info.mutation_queue_size == 0

    def create_and_fill(self, algo: str, metric: str):
        self.client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "k:",
            "SCHEMA", "t", "TAG",
            "v", "VECTOR", algo, "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", metric,
        )
        for i in range(4):
            self.client.hset(
                f"k:{i}",
                mapping={"v": float_to_bytes([float(i), 1.0]), "t": "x"})
        waiters.wait_for_true(self.index_idle)

    def use_rdb_format(self, rdb_v2: str, key_labels: str):
        # V2 removes the key by replaying the saved key list; V1 by the
        # stale-entry scan and the backfill that follow the load. Without key
        # labels, as in RDBs from older versions, HNSW checks the keyspace in
        # LoadTrackedKeys instead of while loading each node.
        self.client.execute_command(
            "CONFIG", "SET", "search.rdb-write-v2", rdb_v2)
        self.client.execute_command(
            "CONFIG", "SET", "search.rdb-read-v2", rdb_v2)
        self.client.execute_command(
            "CONFIG", "SET", "search.rdb-write-v3", key_labels)

    def reload_and_check(self, expected: set):
        # NOSAVE loads the RDB written by the test instead of saving the
        # current state.
        self.client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        waiters.wait_for_true(self.index_idle)
        res = self.client.execute_command(
            "FT.SEARCH", "idx", "*=>[KNN 10 @v $B]", "NOCONTENT",
            "PARAMS", "2", "B", float_to_bytes([1.0, 1.0]), "DIALECT", "2",
        )
        assert set(res[1:]) == expected
        # Search results alone could hide a stale entry; check the index too.
        assert self.info().get_attribute_by_name("v")["index"]["size"] == len(
            expected)

    @pytest.mark.parametrize("algo", ["FLAT", "HNSW"])
    @pytest.mark.parametrize("metric", ["L2", "COSINE"])
    @pytest.mark.parametrize("rdb_v2", ["yes", "no"])
    @pytest.mark.parametrize("key_labels", ["yes", "no"])
    def test_key_expired_before_load(self, algo, metric, rdb_v2, key_labels):
        self.use_rdb_format(rdb_v2, key_labels)
        self.create_and_fill(algo, metric)
        # With active expiry off, k:1 can't be deleted before SAVE writes it.
        self.client.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", "0")
        try:
            self.client.pexpire("k:1", 100)
            self.client.execute_command("SAVE")
            time.sleep(0.2)  # let k:1 expire; the load then drops it
            self.reload_and_check({b"k:0", b"k:2", b"k:3"})
        finally:
            self.client.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", "1")

    @pytest.mark.parametrize("algo", ["FLAT", "HNSW"])
    @pytest.mark.parametrize("metric", ["L2", "COSINE"])
    @pytest.mark.parametrize("rdb_v2", ["yes", "no"])
    @pytest.mark.parametrize("key_labels", ["yes", "no"])
    def test_delete_queued_at_save(self, algo, metric, rdb_v2, key_labels):
        self.use_rdb_format(rdb_v2, key_labels)
        self.create_and_fill(algo, metric)
        self.client.execute_command(
            "FT._DEBUG", "PAUSEPOINT", "SET", "block_mutation_queue")
        # Like TestMutationQueue, write from a separate client while the queue
        # is blocked.
        deleter = threading.Thread(
            target=self.server.get_new_client().delete, args=("k:1",))
        deleter.start()
        try:
            waiters.wait_for_true(lambda: self.info().mutation_queue_size == 1)
            self.client.execute_command("SAVE")
        finally:
            self.client.execute_command(
                "FT._DEBUG", "PAUSEPOINT", "RESET", "block_mutation_queue")
            deleter.join()
        self.reload_and_check({b"k:0", b"k:2", b"k:3"})

    @pytest.mark.parametrize("algo", ["FLAT", "HNSW"])
    @pytest.mark.parametrize("change", ["hdel", "wrong_size", "update"])
    @pytest.mark.parametrize("rdb_v2", ["yes", "no"])
    @pytest.mark.parametrize("key_labels", ["yes", "no"])
    def test_vector_changed_queued_at_save(
            self, algo, change, rdb_v2, key_labels):
        # The key still exists at load, but its vector is gone, has the wrong
        # size or was updated, so V1 relies on the backfill rather than the
        # stale-entry scan.
        self.use_rdb_format(rdb_v2, key_labels)
        self.create_and_fill(algo, "L2")
        self.client.execute_command(
            "FT._DEBUG", "PAUSEPOINT", "SET", "block_mutation_queue")
        writer_client = self.server.get_new_client()
        if change == "hdel":
            writer = threading.Thread(
                target=writer_client.hdel, args=("k:1", "v"))
        elif change == "wrong_size":
            writer = threading.Thread(
                target=writer_client.hset, args=("k:1", "v", "bad"))
        else:
            writer = threading.Thread(
                target=writer_client.hset,
                args=("k:1", "v", float_to_bytes([-5.0, 1.0])))
        writer.start()
        try:
            waiters.wait_for_true(lambda: self.info().mutation_queue_size == 1)
            self.client.execute_command("SAVE")
        finally:
            self.client.execute_command(
                "FT._DEBUG", "PAUSEPOINT", "RESET", "block_mutation_queue")
            writer.join()
        if change != "update":
            self.reload_and_check({b"k:0", b"k:2", b"k:3"})
            return
        self.reload_and_check({b"k:0", b"k:1", b"k:2", b"k:3"})
        # The load keeps the saved vector; the queued update must still land.
        res = self.client.execute_command(
            "FT.SEARCH", "idx", "*=>[KNN 10 @v $B AS d]", "RETURN", "1", "d",
            "PARAMS", "2", "B", float_to_bytes([1.0, 1.0]), "DIALECT", "2",
        )
        distances = {res[i]: float(res[i + 1][1]) for i in range(1, len(res), 2)}
        assert distances[b"k:1"] == 36.0


class TestMutationQueue(ValkeySearchTestCaseDebugMode):
    def append_startup_args(self, args):
        args["search.rdb_write_v2"] = "yes"
        args["search.rdb_read_v2"] = "yes"
        args["search.writer-threads"] = "20"
        return args
    
    def mutation_queue_size(self):
        info = FTInfoParser(self.client.execute_command("ft.info ", index.name))
        return info.mutation_queue_size

    def test_mutation_queue(self):
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        index.create(self.client, True)
        records = make_data()
        #
        # Now, load the data.... But since the mutation queue is blocked it will be stopped....
        #
        client_threads = []
        for i in range(len(records)):
            new_client = self.server.get_new_client()
            t = threading.Thread(target = index.write_data, args=(new_client, i, records[i]) )
            t.start()
            client_threads += [t]
        
        #
        # Now, wait for the mutation queue to get fully loaded
        #
        print("Mutation queue", self.mutation_queue_size())
        waiters.wait_for_true(lambda: self.mutation_queue_size() == len(records))
        print("MUTATION QUEUE LOADED")

        self.client.execute_command("save")

        self.client.execute_command("ft._debug pausepoint reset block_mutation_queue")

        for t in client_threads:
            t.join()

        verify_data(self.client, index)
        os.environ["SKIPLOGCLEAN"] = "1"
        self.server.restart(remove_rdb=False)
        verify_data(self.client, index)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        i = self.client.info("search")
        print("Info: ", i)
        reads = [
            i["search_rdb_load_mutation_entries"],
        ]
        assert reads == [len(records)]

    def get_pausepoint(self, p):
        result = self.client.execute_command(f"ft._debug pausepoint test {p}")
        try:
            return int(result)
        except ValueError:
            assert b"not found" in result
            return 0
    
    def test_multi_exec_queue(self):
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        index.create(self.client, True)
        records = make_data()[:3]
        expected_keys = [index.keyname(i).encode() for i in range(len(records))]
        #
        # Now, load the data as a multi/exec... But this won't block us.
        #
        self.client.execute_command("MULTI")
        for i in range(len(records)):
            index.write_data(self.client, i, records[i])
        self.client.execute_command("EXEC")

        self.client.execute_command("save")
        self.client.execute_command("ft._debug pausepoint reset block_mutation_queue")

        while self.get_pausepoint("block_mutation_queue") > 0:
            time.sleep(0.1)

        i = self.client.info("search")
        assert i["search_rdb_save_multi_exec_entries"] == len(records)
        verify_data(self.client, index, expected_keys)
        os.environ["SKIPLOGCLEAN"] = "1"
        self.server.restart(remove_rdb=False)
        verify_data(self.client, index, expected_keys)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        i = self.client.info("search")
        print("Info: ", i)
        reads = [
            i["search_rdb_load_multi_exec_entries"],
        ]
        assert reads == [len(records)]

    def test_multi_exec_queue_applied_by_bgsave(self):
        """A fork for a snapshot applies the multi/exec queue first (#1651),
        unlike the foreground SAVE above, which persists it as queued entries.
        The group stays under writer-threads (20) and no query runs, so nothing
        else ends it; FT.INFO does not drain."""
        index.create(self.client, True)
        records = make_data()[:3]
        expected_keys = [index.keyname(i).encode() for i in range(len(records))]

        def num_records():
            info = FTInfoParser(self.client.execute_command("ft.info", index.name))
            return info.num_records

        self.client.execute_command("MULTI")
        for i in range(len(records)):
            index.write_data(self.client, i, records[i])
        self.client.execute_command("EXEC")
        # Still queued: nothing has ended the group on this node.
        assert num_records() == 0

        self.client.execute_command("bgsave")
        waiters.wait_for_true(
            lambda: self.client.info("persistence")["rdb_bgsave_in_progress"] == 0
        )
        # The pre-fork drain indexed the group in the parent.
        assert num_records() == len(records) * len(index.fields)

        # restart() stops the server with SHUTDOWN NOSAVE, so this reloads the
        # RDB the BGSAVE child wrote: the group is there as indexed records, not
        # as queued multi/exec entries, and is served before any query runs.
        self.server.restart(remove_rdb=False)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        assert self.client.info("search")["search_rdb_load_multi_exec_entries"] == 0
        assert num_records() == len(records) * len(index.fields)
        verify_data(self.client, index, expected_keys)

    def test_multi_exec_orphan_key_skipped_still_searchable(self):
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        index.create(self.client, True)
        records = make_data()[:3]
        expected_keys = [index.keyname(i).encode() for i in range(len(records))]

        # Persist a consistent queue so reload can create the orphan.
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        self.client.execute_command("MULTI")
        for i in range(len(records)):
            index.write_data(self.client, i, records[i])
        self.client.execute_command("EXEC")
        self.client.execute_command("save")
        assert self.client.info("search")["search_rdb_save_multi_exec_entries"] == len(records)
        self.client.execute_command("ft._debug pausepoint reset block_mutation_queue")
        while self.get_pausepoint("block_mutation_queue") > 0:
            time.sleep(0.1)

        # Reload drains the mutation map but restores the queued keys.
        os.environ["SKIPLOGCLEAN"] = "1"
        self.server.restart(remove_rdb=False)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        assert self.client.info("search")["search_rdb_load_multi_exec_entries"] == len(records)
        # Let reload mutations drain so the queued keys are orphaned.
        waiters.wait_for_true(lambda: self.mutation_queue_size() == 0)

        # The orphan must be skipped and the rewritten RDB must remain readable.
        self.client.execute_command("save")
        assert self.client.ping()
        i = self.client.info("search")
        assert i["search_rdb_save_multi_exec_orphans_skipped"] == len(records)
        assert i["search_rdb_save_multi_exec_entries"] == 0

        # The serialized key list keeps the records searchable.
        verify_data(self.client, index, expected_keys)
        self.server.restart(remove_rdb=False)
        verify_data(self.client, index, expected_keys)

    def test_multi_exec_orphan_key_saved_on_first_save(self):
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        self.client.execute_command("CONFIG SET search.writer-threads 2")
        non_vector_index.create(self.client, True)

        key = non_vector_index.keyname(0)
        initial_data = non_vector_index.make_data(0)
        updated_data = non_vector_index.make_data(0)
        updated_data["n"] = "1"

        # Keep the queued key below the two-worker drain threshold.
        self.client.execute_command("FT._DEBUG PAUSEPOINT SET block_mutation_queue")
        writer_client = self.server.get_new_client()
        writer_thread, _, writer_error = run_in_thread(
            lambda: non_vector_index.write_data(writer_client, 0, initial_data)
        )

        waiters.wait_for_true(
            lambda: self.get_pausepoint("block_mutation_queue") > 0
        )

        # MULTI/EXEC merges into the tracked record and leaves K queued.
        self.client.execute_command("MULTI")
        non_vector_index.write_data(self.client, 0, updated_data)
        self.client.execute_command("EXEC")

        # The worker now erases K from the map while the queue retains it.
        self.client.execute_command("FT._DEBUG PAUSEPOINT RESET block_mutation_queue")
        writer_thread.join()
        assert writer_error[0] is None

        # The first SAVE must skip the orphan instead of aborting.
        self.client.execute_command("SAVE")
        assert self.client.ping()
        info = self.client.info("search")
        assert info["search_rdb_save_multi_exec_orphans_skipped"] == 1
        assert info["search_rdb_save_multi_exec_entries"] == 0
        assert self.client.exists(key)

        self.server.restart(remove_rdb=False)
        waiters.wait_for_true(
            lambda: non_vector_index.backfill_complete(self.client)
        )
        search_results = do_search(self.client, non_vector_index, "@n:[1 1]")
        assert key.encode() in search_results

    def test_saverestore_backfill(self):
        #
        # Delay the backfill and ensure that with new format we will trigger the backfill....
        #
        self.client.execute_command("FT._DEBUG CONTROLLED_VARIABLE SET StopBackfill yes")
        load_data(self.client)
        index.create(self.client, False)
        self.client.execute_command("save")

        os.environ["SKIPLOGCLEAN"] = "1"
        self.server.restart(remove_rdb=False)
        index.wait_for_backfill_complete(self.client)
        verify_data(self.client, index)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        i = self.client.info("search")
        print("Info: ", i)
        reads = [
            i["search_backfill_hash_keys"],
        ]
        assert reads == [len(make_data())]

    @pytest.mark.parametrize("save_while_pending", [True, False], ids=["pending", "ready"])
    def test_saverestore_backfill_last_write(self, save_while_pending):
        self.client.config_set("search.info-developer-visible", "yes")
        # One cron tick scans both keys, but only one queues a write.
        idx = Index("idx", [Tag("color")], prefixes=["doc:"])
        self.client.hset("doc:1", "color", "red")
        self.client.hset("other:1", "color", "blue")
        self.client.execute_command("FT._DEBUG PAUSEPOINT SET mutation_processing")
        try:
            idx.create(self.client, wait_for_backfill=False)
            waiters.wait_for_true(lambda: self.get_pausepoint("mutation_processing") == 1)
            info = idx.info(self.client)
            assert info.backfill_in_progress
            assert info.state == "backfill_in_progress"
            assert info.backfill_complete_percent == 0.5
            if save_while_pending:
                self.client.execute_command("SAVE")
        finally:
            self.client.execute_command("FT._DEBUG PAUSEPOINT RESET mutation_processing")

        idx.wait_for_backfill_complete(self.client)
        info = idx.info(self.client)
        assert not info.backfill_in_progress
        assert info.state == "ready"
        assert info.backfill_complete_percent == 1.0
        if not save_while_pending:
            self.client.execute_command("SAVE")

        # Read the flag from the chosen snapshot without overwriting it.
        self.client.execute_command("DEBUG", "RELOAD", "NOSAVE")
        stats = self.client.info("search")
        assert stats["search_rdb_load_backfilling_indexes"] == int(save_while_pending)

    def test_saverestore_backfill_only(self):
        #
        # Fill the mutation queue with only backfills on an index that's not done backfilling and assert that no keys get saved.
        #
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        self.client.execute_command("FT._DEBUG CONTROLLED_VARIABLE SET StopBackfill yes")
        load_data(self.client)
        index.create(self.client, False)
        self.client.execute_command("save")

        i = self.client.info("search")
        assert i["search_rdb_save_keys"] == 0
        assert i["search_rdb_save_mutation_entries"] == 0
        assert i["search_rdb_save_backfilling_indexes"] == 1
        os.environ["SKIPLOGCLEAN"] = "1"
        self.server.restart(remove_rdb=False)
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        i = self.client.info("search")
        assert i["search_rdb_load_keys"] == 0
        assert i["search_rdb_load_mutation_entries"] == 0
        assert i["search_rdb_load_backfilling_indexes"] == 1

    def test_saverestore_backfill_rewrite(self):
        #
        # test that overwrites of keys that are marked as backfilling properly get converted to non-backfills
        #
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        load_data(self.client)
        index.create(self.client, False)
        records = make_data()

        waiters.wait_for_true(lambda: self.mutation_queue_size() == len(records))

        self.client.execute_command("save")

        i = self.client.info("search")
        assert i["search_rdb_save_keys"] == len(records)
        assert i["search_rdb_save_mutation_entries"] == 0
        assert i["search_rdb_save_backfilling_indexes"] == 1

        #
        # Now overwrite them -- remember this will block
        #
        client_threads = []
        for i in range(len(records)):
            new_client = self.server.get_new_client()
            t = threading.Thread(target = index.write_data, args=(new_client, i, records[i]) )
            t.start()
            client_threads += [t]
        
        #
        # we need to wait for the mutation queue to get fully loaded
        #
        # Oddly, the queue size reported doesn't account for re-writes of the same key
        #
        waiters.wait_for_true(lambda: self.mutation_queue_size() == 2 * len(records))
        
        self.client.execute_command("save")

        i = self.client.info("search")
        assert i["search_rdb_save_keys"] == 2 * len(records)
        assert i["search_rdb_save_mutation_entries"] == len(records)
        assert i["search_rdb_save_backfilling_indexes"] == 2

        self.client.execute_command("ft._debug PAUSEPOINT RESET block_mutation_queue")

        waiters.wait_for_true(lambda: self.mutation_queue_size() == 0)

    def test_mutation_queue_drain_on_save(self):
        self.client.execute_command("CONFIG SET search.drain-mutation-queue-on-save yes")
        self.client.execute_command("CONFIG SET search.writer-threads 1")
        self.client.execute_command("CONFIG SET search.info-developer-visible yes")
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        index.create(self.client, True)
        records = make_data(num_vectors=100)

        #
        # Now, load the data.... But since the mutation queue is blocked it will be stopped....
        #
        client_threads = []
        for i in range(len(records)):
            new_client = self.server.get_new_client()
            t = threading.Thread(target = index.write_data, args=(new_client, i, records[i]) )
            t.start()
            client_threads += [t]

        #
        # Now, wait for the mutation queue to get fully loaded
        #
        print("Mutation queue", self.mutation_queue_size())
        waiters.wait_for_true(lambda: self.mutation_queue_size() == len(records))
        print("MUTATION QUEUE LOADED")

        #
        # Unblock mutation queue and then save. Unblockig must be done first or save would block PAUSEPOINT command.
        #
        self.client.execute_command("ft._debug PAUSEPOINT RESET block_mutation_queue")
        self.client.execute_command("save")
        for t in client_threads:
            t.join()

        # RDB save is expected to have 0 mutation entries
        i = self.client.info("search")
        save_mutation_entries = i["search_rdb_save_mutation_entries"]
        assert save_mutation_entries == 0

    def test_mutation_queue_drain_on_bgsave_child(self):
        """BGSAVE forks a child — drain must not hang on a frozen queue."""
        self.client.execute_command("CONFIG SET search.drain-mutation-queue-on-save yes")
        self.client.execute_command("CONFIG SET search.writer-threads 1")
        self.client.execute_command("ft._debug PAUSEPOINT SET block_mutation_queue")
        index.create(self.client, True)
        records = make_data(num_vectors=100)

        # Load data with blocked mutation queue so entries stay queued
        client_threads = []
        for i in range(len(records)):
            new_client = self.server.get_new_client()
            t = threading.Thread(target=index.write_data, args=(new_client, i, records[i]))
            t.start()
            client_threads += [t]

        waiters.wait_for_true(lambda: self.mutation_queue_size() == len(records))

        # Unblock writer thread then immediately BGSAVE — fork will snapshot
        # while queue is still non-empty. Child must not hang.
        self.client.execute_command("ft._debug PAUSEPOINT RESET block_mutation_queue")
        self.client.execute_command("BGSAVE")
        waiters.wait_for_true(
            lambda: self.client.info('persistence')['rdb_bgsave_in_progress'] == 0
        )

        for t in client_threads:
            t.join()
