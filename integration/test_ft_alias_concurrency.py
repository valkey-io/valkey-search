"""
The defined-behavior table of docs/commands/ft.alias.md ("Concurrency
and failure behavior"), one case per row. R20 has no case here: the
version gate tests in test_ft_alias_cluster.py cover it.

Rows R1-R16 run client 1's command on node0 and client 2's on node1:
- concurrent: both nodes hold every incoming metadata reconcile
  (PauseReconcileApply), each command is issued and written locally, then
  both are released;
- sequential: the second command is issued after the first replied and the
  metadata settled.
Each runs in both issue orders. R18 and R19 are single scenarios. Every
case asserts the converged state on all primaries and the exact replies.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import pytest
from valkey import ResponseError
from valkey_search_test_case import ValkeySearchClusterTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker  # noqa: F401
from valkeytestframework.util import waiters
from ft_info_parser import FTInfoParser
from test_ft_alias_cluster import (
    _flat_all_aliases,
    metadata_header,
    metadata_state,
    reply_text,
    settle_metadata,
)
from utils import IndexingTestHelper

A, B, C = "idx_a", "idx_b", "idx_c"
OK = "OK"
TIMEOUT = "Unable to contact all cluster members"
ALIAS_EXISTS = "Alias already exists"
NO_ALIAS = "Alias does not exist"


def not_found(index):
    return f"Index with name '{index}' not found in database 0"


def create(index, fields=1):
    """FT.CREATE of `index` with `fields` attributes; the count tells two
    definitions apart."""
    schema = ["category", "TAG", "price", "NUMERIC"][:2 * fields]
    return ("FT.CREATE", index, "ON", "HASH", "PREFIX", "1", f"{index}:",
            "SCHEMA", *schema)


def add(alias, index):
    return ("FT.ALIASADD", alias, index)


def update(alias, index):
    return ("FT.ALIASUPDATE", alias, index)


def delete(alias):
    return ("FT.ALIASDEL", alias)


def drop(index):
    return ("FT.DROPINDEX", index)


ABC = {A: 1, B: 1, C: 1}


def without(*names):
    return {k: v for k, v in ABC.items() if k not in names}


@dataclass
class Outcome:
    aliases: dict
    replies: tuple
    indexes: dict = field(default_factory=lambda: dict(ABC))
    # Name -> index it resolves to through FT.INFO, where that is not the
    # alias's own target.
    resolves: dict = field(default_factory=dict)
    # Alias -> target for aliases shadowed by an index of their name: not
    # listed until that index is dropped.
    shadowed: dict = field(default_factory=dict)

    def flat_aliases(self):
        return [name.encode() for pair in sorted(self.aliases.items())
                for name in pair]


@dataclass
class Row:
    setup: list
    commands: tuple
    # Acceptable concurrent outcomes; more than one where a hash decides.
    concurrent: list
    sequential: dict  # issue order -> Outcome


P_A = [add("p", A)]

ROWS = {
    "R1": Row([], (add("p", A), add("p", B)),
              [Outcome({"p": A}, (OK, TIMEOUT)),
               Outcome({"p": B}, (TIMEOUT, OK))],
              {"12": Outcome({"p": A}, (OK, ALIAS_EXISTS)),
               "21": Outcome({"p": B}, (ALIAS_EXISTS, OK))}),
    "R2": Row([], (add("p", A), add("q", A)),
              [Outcome({"p": A, "q": A}, (OK, OK))],
              {"12": Outcome({"p": A, "q": A}, (OK, OK)),
               "21": Outcome({"p": A, "q": A}, (OK, OK))}),
    "R3": Row([], (add("p", A), add("q", B)),
              [Outcome({"p": A, "q": B}, (OK, OK))],
              {"12": Outcome({"p": A, "q": B}, (OK, OK)),
               "21": Outcome({"p": A, "q": B}, (OK, OK))}),
    "R4": Row(P_A, (delete("p"), add("q", A)),
              [Outcome({"q": A}, (OK, OK))],
              {"12": Outcome({"q": A}, (OK, OK)),
               "21": Outcome({"q": A}, (OK, OK))}),
    "R5": Row(P_A, (update("p", B), update("p", C)),
              [Outcome({"p": B}, (OK, TIMEOUT)),
               Outcome({"p": C}, (TIMEOUT, OK))],
              {"12": Outcome({"p": C}, (OK, OK)),
               "21": Outcome({"p": B}, (OK, OK))}),
    "R6": Row(P_A, (update("p", B), delete("p")),
              [Outcome({"p": B}, (OK, TIMEOUT))],
              {"12": Outcome({}, (OK, OK)),
               "21": Outcome({"p": B}, (OK, OK))}),
    "R7": Row([], (add("p", A), drop(A)),
              [Outcome({}, (TIMEOUT, OK), without(A))],
              {"12": Outcome({}, (OK, OK), without(A)),
               "21": Outcome({}, (not_found(A), OK), without(A))}),
    "R8": Row(P_A, (add("q", A), drop(A)),
              [Outcome({}, (TIMEOUT, OK), without(A))],
              {"12": Outcome({}, (OK, OK), without(A)),
               "21": Outcome({}, (not_found(A), OK), without(A))}),
    "R9": Row(P_A, (update("p", B), drop(A)),
              [Outcome({"p": B}, (OK, OK), without(A))],
              {"12": Outcome({"p": B}, (OK, OK), without(A)),
               "21": Outcome({"p": B}, (OK, OK), without(A))}),
    "R10": Row(P_A, (update("p", B), drop(B)),
               [Outcome({}, (TIMEOUT, OK), without(B))],
               {"12": Outcome({}, (OK, OK), without(B)),
                "21": Outcome({"p": A}, (not_found(B), OK), without(B))}),
    "R11": Row(P_A, (delete("p"), drop(A)),
               [Outcome({}, (OK, OK), without(A))],
               {"12": Outcome({}, (OK, OK), without(A)),
                "21": Outcome({}, (OK, OK), without(A))}),
    "R15": Row([], (add("q", A), create("q")),
               [Outcome({}, (OK, OK), {**ABC, "q": 1}, {"q": "q"}, {"q": A})],
               {"12": Outcome({}, (OK, OK), {**ABC, "q": 1}, {"q": "q"},
                              {"q": A}),
                "21": Outcome({}, (OK, OK), {**ABC, "q": 1}, {"q": "q"},
                              {"q": A})}),
    "R16": Row(P_A, (delete("p"), delete("p")),
               [Outcome({}, (OK, OK))],
               {"12": Outcome({}, (OK, NO_ALIAS)),
                "21": Outcome({}, (NO_ALIAS, OK))}),
}


def _cases():
    for row in ROWS:
        for mode in ("concurrent", "sequential"):
            for order in ("12", "21"):
                yield pytest.param(row, mode, order,
                                   id=f"{row}-{mode}-{order}")


def _execute(node, *args):
    try:
        return node.execute_command(*args)
    except ResponseError as e:
        return e


def _set(node, variable, value):
    assert node.execute_command(
        "FT._DEBUG", "CONTROLLED_VARIABLE", "SET", variable, value) == b"OK"


def _hold_reconcile(node, hold):
    _set(node, "PauseReconcileApply", "yes" if hold else "no")


def _state(node):
    indexes = {}
    for name in IndexingTestHelper.get_ft_list(node):
        indexes[name] = len(FTInfoParser(
            node.execute_command("FT.INFO", name)).attributes)
    return indexes, _flat_all_aliases(node)


class TestFTAliasConcurrency(ValkeySearchClusterTestCaseDebugMode):

    def get_config_file_lines(self, testdir, port):
        # Long enough for a held command's check to pass after the release.
        return super().get_config_file_lines(testdir, port) + [
            "search.ft-info-timeout-ms 4000"]

    def _primaries(self):
        return [self.new_client_for_primary(i)
                for i in range(self.CLUSTER_SIZE)]

    def _setup(self, commands):
        node0 = self.new_client_for_primary(0)
        for index in (A, B, C):
            assert node0.execute_command(*create(index)) == b"OK"
        for command in commands:
            assert node0.execute_command(*command) == b"OK"
        for index in (A, B, C):
            IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
                self._primaries(), index)
        settle_metadata(self._primaries())

    def _run_concurrent(self, commands, order):
        """Issue both commands while node0 and node1 hold every reconcile,
        each after the previous one has written locally, then release."""
        writers = [self.new_client_for_primary(i) for i in (0, 1)]
        watchers = [self.new_client_for_primary(i) for i in (0, 1)]
        for node in watchers:
            _hold_reconcile(node, True)
        futures = [None, None]
        with ThreadPoolExecutor() as executor:
            for i in ((0, 1) if order == "12" else (1, 0)):
                before = metadata_header(watchers[i])
                futures[i] = executor.submit(
                    _execute, writers[i], *commands[i])
                waiters.wait_for_true(
                    lambda: futures[i].done() or
                    metadata_header(watchers[i]) != before)
            for node in watchers:
                _hold_reconcile(node, False)
            settle_metadata(self._primaries())
            replies = [future.result() for future in futures]
        settle_metadata(self._primaries())
        return replies

    def _run_sequential(self, commands, order):
        writers = [self.new_client_for_primary(i) for i in (0, 1)]
        replies = [None, None]
        for i in ((0, 1) if order == "12" else (1, 0)):
            replies[i] = _execute(writers[i], *commands[i])
            settle_metadata(self._primaries())
        return replies

    def _check(self, outcomes, replies):
        """Every primary holds one of `outcomes`, the same one, and the
        replies are that outcome's."""
        state = _state(self.new_client_for_primary(0))
        matching = [o for o in outcomes
                    if state == (o.indexes, o.flat_aliases())]
        assert matching, f"state {state} is none of {outcomes}"
        outcome = matching[0]
        for node in self._primaries():
            assert _state(node) == state
            for name, index in outcome.resolves.items():
                assert FTInfoParser(node.execute_command(
                    "FT.INFO", name)).index_name == index
        assert tuple(reply_text(r) for r in replies) == outcome.replies
        if outcome.shadowed:
            node0 = self.new_client_for_primary(0)
            for name in outcome.shadowed:
                assert node0.execute_command("FT.DROPINDEX", name) == b"OK"
            settle_metadata(self._primaries())
            listed = Outcome({**outcome.aliases, **outcome.shadowed}, ())
            for node in self._primaries():
                assert _flat_all_aliases(node) == listed.flat_aliases()

    @pytest.mark.parametrize("row, mode, order", list(_cases()))
    def test_row(self, row, mode, order):
        spec = ROWS[row]
        self._setup(spec.setup)
        if mode == "concurrent":
            replies = self._run_concurrent(spec.commands, order)
            self._check(spec.concurrent, replies)
        else:
            replies = self._run_sequential(spec.commands, order)
            self._check([spec.sequential[order]], replies)

    @pytest.mark.parametrize("mode", ["concurrent", "sequential"])
    def test_r18_delete_then_add_while_a_node_is_cut_off(self, mode):
        """R18: FT.ALIASDEL p, then FT.ALIASADD p->A on the same node, while
        node2 holds every reconcile."""
        self._setup(P_A)
        cut_off = self.new_client_for_primary(2)
        watcher = self.new_client_for_primary(0)
        _hold_reconcile(cut_off, True)
        if mode == "sequential":
            replies = [_execute(self.new_client_for_primary(0), *delete("p")),
                       _execute(self.new_client_for_primary(0), *add("p", A))]
        else:
            with ThreadPoolExecutor() as executor:
                before = metadata_header(watcher)
                deleted = executor.submit(
                    _execute, self.new_client_for_primary(0), *delete("p"))
                waiters.wait_for_true(
                    lambda: metadata_header(watcher) != before)
                added = executor.submit(
                    _execute, self.new_client_for_primary(0), *add("p", A))
                replies = [deleted.result(), added.result()]
        _hold_reconcile(cut_off, False)
        settle_metadata(self._primaries())
        self._check([Outcome({"p": A}, (TIMEOUT, OK))], replies)

    def test_r19_restart_empty_then_alias_before_sync(self):
        """R19: node1 restarts empty and creates A and p->A before it has
        synced; the cluster's newer A wins and p is dead."""
        node0 = self.new_client_for_primary(0)
        self._setup([drop(A), create(A)])
        index_entry = next(k for k in metadata_state(node0)[1]
                           if k[0] == "vs_index_schema" and k[1].endswith(A))
        cluster_a = metadata_state(node0)[1][index_entry]

        self.get_primary(1).restart(remove_rdb=True)
        node1 = self.new_client_for_primary(1)
        _hold_reconcile(node1, True)
        assert IndexingTestHelper.get_ft_list(node1) == set()
        _execute(node1, *create(A))
        replies = [_execute(node1, *add("p", A))]
        _hold_reconcile(node1, False)
        settle_metadata(self._primaries())

        assert [reply_text(r) for r in replies] == [TIMEOUT]
        for node in self._primaries():
            entries = metadata_state(node)[1]
            assert entries[index_entry] == cluster_a
            assert any(kind == "vs_alias" for kind, _ in entries)
            assert _flat_all_aliases(node) == []
            with pytest.raises(ResponseError):
                node.execute_command("FT.INFO", "p")
