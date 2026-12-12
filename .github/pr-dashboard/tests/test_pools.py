"""fetch_pools(): reading .github/reviewer-pools.json, what degrades with a warning and what fails the run."""

import io
import json
import unittest
import urllib.error
from contextlib import redirect_stderr

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    NOW, node, user,
)
import generate as g  # noqa: E402


class PoolsTest(unittest.TestCase):
    """The pools file: decoded strictly, repeated or padded logins repaired with a warning, missing or unusable content degrades, any other failure fails the run."""

    def fetch(self, result):
        orig = g.request

        def fake(url, token, body=None, attempts=3):
            self.assertIn("/contents/.github/reviewer-pools.json", url)
            if isinstance(result, Exception):
                raise result
            return result
        g.request = fake
        err = io.StringIO()
        try:
            with redirect_stderr(err):
                return g.fetch_pools("t", "o", "r"), err.getvalue()
        finally:
            g.request = orig

    @staticmethod
    def content(obj):
        raw = obj if isinstance(obj, str) else json.dumps(obj)
        return {"content": __import__("base64").b64encode(raw.encode()).decode()}

    def http(self, code):
        # An HTTPError holds its body open; close it after the test, or Python 3.14 warns "Implicitly cleaning up".
        e = urllib.error.HTTPError("u", code, "err", {}, io.BytesIO(b""))
        self.addCleanup(e.close)
        return e

    def test_reads_pools(self):
        out, err = self.fetch(self.content({"firstPass": ["a"], "maintainers": ["b", "c"]}))
        self.assertEqual((out, err), ((["a"], ["b", "c"]), ""))

    def test_missing_file_degrades(self):
        out, err = self.fetch(self.http(404))
        self.assertIsNone(out)
        self.assertIn("warning: reviewer pools unavailable (file not found", err)

    def test_unusable_content_degrades(self):
        for result in ({}, {"content": "!!"}, self.content("not json"), self.content([1]), self.content("null"),
                       self.content({}), self.content({"firstPass": ["a"]}), self.content({"maintainers": ["b"]}),
                       self.content({"firstPass": "a", "maintainers": []}),
                       self.content({"firstPass": ["a", ""], "maintainers": []}),
                       self.content({"firstPass": [], "maintainers": [{"login": "x"}]})):
            out, err = self.fetch(result)
            self.assertIsNone(out, result)
            self.assertIn("warning: reviewer pools unavailable (unusable content", err)

    def test_invalid_trailing_base64_degrades(self):
        good = self.content({"firstPass": ["a"], "maintainers": ["b"]})["content"]
        out, err = self.fetch({"content": good + "!!!"})
        self.assertIsNone(out)
        self.assertIn("warning: reviewer pools unavailable (unusable content: Error(", err)

    def test_repeat_inside_a_pool_is_dropped(self):
        out, err = self.fetch(self.content({"firstPass": ["a", "b", "a"], "maintainers": ["c"]}))
        self.assertEqual((out, err), ((["a", "b"], ["c"]),
                                      "warning: reviewer pools: login 'a' in firstPass is already in firstPass, "
                                      "dropped the repeat\n"))

    def test_repeat_across_pools_stays_first_pass(self):
        out, err = self.fetch(self.content({"firstPass": ["a", "b"], "maintainers": ["c", "a"]}))
        self.assertEqual((out, err), ((["a", "b"], ["c"]),
                                      "warning: reviewer pools: login 'a' in maintainers is already in firstPass, "
                                      "dropped the repeat\n"))

    def test_case_only_variant_keeps_both(self):
        out, err = self.fetch(self.content({"firstPass": ["Alice"], "maintainers": ["alice"]}))
        self.assertEqual((out, err), ((["Alice"], ["alice"]),
                                      "warning: reviewer pools: login 'alice' in maintainers differs only in case "
                                      "from 'Alice' in firstPass, kept both\n"))

    def test_padded_login_is_stripped_then_a_repeat(self):
        out, err = self.fetch(self.content({"firstPass": ["alice", "alice "], "maintainers": [" bob\t"]}))
        self.assertEqual(out, (["alice"], ["bob"]))
        self.assertEqual(err.splitlines(), [
            "warning: reviewer pools: login 'alice ' in firstPass has surrounding whitespace, using 'alice'",
            "warning: reviewer pools: login 'alice' in firstPass is already in firstPass, dropped the repeat",
            "warning: reviewer pools: login ' bob\\t' in maintainers has surrounding whitespace, using 'bob'"])

    def test_blank_login_is_unusable(self):
        for blank in (" ", "\t "):
            out, err = self.fetch(self.content({"firstPass": ["a", blank], "maintainers": []}))
            self.assertIsNone(out)
            self.assertEqual(err, "warning: reviewer pools unavailable (unusable content: ValueError('firstPass must "
                                  "be a list of non-empty logins')), everyone is shown as not in a pool\n")

    def test_wrapped_base64_is_accepted(self):
        pools = {"firstPass": [f"reviewer-{i}" for i in range(9)], "maintainers": ["m1", "m2", "m3", "m4"]}
        flat = self.content(pools)["content"]
        wrapped = "\n".join(flat[i:i + 60] for i in range(0, len(flat), 60)) + "\n"
        self.assertGreater(wrapped.count("\n"), 2)
        out, err = self.fetch({"content": wrapped})
        self.assertEqual((out, err), ((pools["firstPass"], pools["maintainers"]), ""))

    def test_other_failures_fail_the_run(self):
        for exc in (self.http(503), self.http(500), self.http(403), self.http(429),
                    urllib.error.URLError("down"), TimeoutError("slow")):
            with self.assertRaises(type(exc), msg=repr(exc)):
                self.fetch(exc)

    def test_build_marks_pools_missing(self):
        orig = (g.fetch_pools, g.fetch_prs)
        g.fetch_pools = lambda *a: None
        g.fetch_prs = lambda *a: [node(requested=[user("fp1")])]
        try:
            data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertTrue(data["poolsMissing"])
        self.assertEqual([u["pool"] for u in data["people"]], ["other"])


if __name__ == "__main__":
    unittest.main()
