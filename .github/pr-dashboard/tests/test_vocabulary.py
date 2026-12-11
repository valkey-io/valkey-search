"""One vocabulary: the turn, approval-tag, idle-range and backport-state keys the generators write are the keys the
page scripts know. A turn, tag, range or state added on one side only fails here, naming the table that misses it."""

import re
import unittest

import helpers as h  # noqa: E402  (helpers puts the generators on sys.path)
from helpers import needs_node, read_src, reviewers_page  # noqa: E402
import backports as bp  # noqa: E402
import generate as g  # noqa: E402


class VocabularyTest(unittest.TestCase):
    @needs_node
    def test_turns_and_tags(self):
        got = reviewers_page("console.log(JSON.stringify({order: STAGE_ORDER, cls: Object.keys(STAGE_CLASS),"
                             " tip: Object.keys(STAGE_TIP), card: Object.keys(TURN_CARD_LABEL), cards: cards.map(c => c[0]),"
                             " tags: TAG_ORDER, label: Object.keys(TAG_LABEL), who: Object.keys(TAG_WHO)}));")
        turns = list(g.STAGES)
        self.assertEqual(got["order"], turns)  # read from the page data, so the rule order is generate.STAGES
        for table in ("cls", "tip", "card"):
            self.assertEqual(sorted(got[table]), sorted(turns), f"{table}: one entry per turn of generate.STAGES")
        self.assertEqual([k for k in got["cards"] if k in turns], turns)  # one headline card per turn, in rule order
        self.assertEqual(got["tags"], list(g.APPROVAL_TAGS))
        for table in ("label", "who"):
            self.assertEqual(sorted(got[table]), sorted(g.APPROVAL_TAGS), f"{table}: one entry per approval tag")
        self.assertEqual(sorted(g.POOL_TAG.values()), sorted(g.APPROVAL_TAGS))

    @needs_node
    def test_idle_ranges(self):
        got = reviewers_page("console.log(JSON.stringify(IDLE.map(x => x[0])));")
        self.assertEqual(got, list(g.idle_ranges([])), "IDLE (reviewers.html): one entry per range of generate.idle_ranges()")
        self.assertIn(">14d", g.summarize([], h.NOW)["idleHuman"], "reviewers.html reads idleHuman['>14d']")

    def test_author_turn_columns(self):
        self.assertEqual(sorted(g.AUTHOR_TURN_FIELDS), sorted(g.STAGES), "AUTHOR_TURN_FIELDS: one field per turn")
        columns = re.findall(r'data-k="(\w+)"', read_src("authors.html"))
        for field in g.AUTHOR_TURN_FIELDS.values():
            self.assertIn(field, columns, f"Author View has no column for {field}")

    @needs_node
    def test_backport_states(self):
        with h.boards_patch():
            data = bp.build(h.raw_fixture(eligibility=h.EL), h.NOW, fetch=h.fake_fetch)
        got = h.backports_page(data, "console.log(JSON.stringify({order: STATE_ORDER, state: Object.keys(STATE),"
                                " pill: Object.keys(STATE).filter(k => STATE[k].cls && STATE[k].pill && STATE[k].tip),"
                                " name: Object.keys(STATE).filter(k => STATE[k].name), labels: [BOARD_MARKED, BOARD_DONE]}));")
        self.assertEqual(got["state"], list(bp.STATES), "STATE: one entry per backports.STATES, in its order")
        self.assertEqual(got["name"], list(bp.STATES), "STATE: every state has a filter name")
        # The tables list every state but backported, which has no row there; each of those has a pill and a tip.
        self.assertEqual(got["order"] + ["backported"], list(bp.STATES))
        self.assertEqual(got["pill"], got["order"])
        self.assertEqual(got["labels"], [bp.MARKED_LABEL, bp.DONE_LABEL])


if __name__ == "__main__":
    unittest.main()
