"""The site: the files written, the shared assets and their versions, the nav, rendering the data into a template, and
needs_node.
"""

import hashlib
import importlib
import json
import os
import re
import shutil
import tempfile
import unittest
from unittest import mock

from helpers import (  # noqa: E402  (helpers puts the generators on sys.path)
    needs_node, node, read_src, run_page, site_data,
)
import backports as bp  # noqa: E402
import generate as g  # noqa: E402


class SiteTest(unittest.TestCase):
    """The site layout: Home, the pages, shared assets, one data.json, relative links."""

    PAGES = {"main.html": ("./", "Home"), "reviewers.html": ("../", "Review Tracking"), "authors.html": ("../", "Author View")}

    def test_write_site_layout(self):
        data = site_data()
        with tempfile.TemporaryDirectory() as out:
            g.write_site(out, data)
            files = sorted(os.path.relpath(os.path.join(d, f), out) for d, _, fs in os.walk(out) for f in fs)
            self.assertEqual(files, ["assets/shared.css", "assets/shared.js", "authors/index.html", "data.json",
                                     "index.html", "reviewers/index.html"])
            with open(os.path.join(out, "data.json"), encoding="utf-8") as f:
                self.assertEqual(json.load(f), json.loads(json.dumps(data)))
            for name in g.ASSETS:
                with open(os.path.join(out, "assets", name), encoding="utf-8") as f:
                    self.assertEqual(f.read(), read_src(name))
            embedded = {}
            for _, path, _ in g.SITE_PAGES:
                with open(os.path.join(out, path), encoding="utf-8") as f:
                    embedded[path] = json.loads(re.search(r"const DATA = (.*);\nconst ROOT", f.read()).group(1))
        # The reviewers page carries the same data as before; the main page only what it shows.
        self.assertEqual(embedded["reviewers/index.html"],
                         json.loads(json.dumps({k: v for k, v in data.items() if k not in ("authors", "backports")})))
        self.assertEqual(set(embedded["authors/index.html"]), set(data) - {"people", "poolsMissing", "backports"})
        self.assertEqual(set(embedded["index.html"]), {"repo", "generatedAt", "generatedAtIso", "stageLabels", "summary",
                                                       "authors", "backports"})

    def test_pages_load_shared_assets_by_relative_paths(self):
        for template, (root, label) in self.PAGES.items():
            src = read_src(template)
            self.assertIn(f'<link rel="stylesheet" href="{root}assets/shared.css">', src)
            self.assertIn(f'<script src="{root}assets/shared.js"></script>', src)
            self.assertIn(f'const ROOT = "{root}";', src)
            self.assertIn(f'siteNav("{label}");', src)
            self.assertIn('<nav class="site" id="nav" aria-label="Dashboards"></nav>', src)
            self.assertNotIn("<style", src)  # every style is in shared.css
            # No absolute site path: the site is served under a path prefix.
            for m in re.finditer(r'(?:href|src)="([^"$]*)', src):
                self.assertFalse(m.group(1).startswith("/"), (template, m.group(0)))
        # The shared helpers live once, in shared.js.
        for name in ("const esc", "const since", "const dur", "const prCells", "function checksCell", "function freshness",
                     "const cards", "function sortable", "const stat", "const NUM_HEAD", "function fillTurnTagFilters",
                     "const matchesTurnTag", "const prFooter"):
            self.assertEqual(sum(read_src(t).count(name) for t in self.PAGES), 0, name)
            self.assertEqual(read_src("shared.js").count(name), 1, name)

    @needs_node
    def test_nav_marks_the_current_page(self):
        for template, (root, label) in self.PAGES.items():
            for proto, idx in (("https:", ""), ("file:", "index.html")):
                got = run_page(template, site_data(), 'console.log(JSON.stringify(FAKE.els.nav.innerHTML));',
                               root=root, pre=f'globalThis.location = {{protocol: "{proto}"}};\n')
                links = re.findall(r'<a href="([^"]*)"( aria-current="page")?>([^<]*)</a>', got)
                self.assertEqual([(h, n) for h, _, n in links],
                                 [(root + p + idx, n) for p, n in (("", "Home"), ("reviewers/", "Review Tracking"),
                                                                   ("backports/", "Backport Tracking"), ("authors/", "Author View"))])
                self.assertEqual([n for _, cur, n in links if cur], [label])

    @needs_node
    def test_nav_centres_the_current_tab(self):
        # At phone width the tabs scroll inside their bar; the bar starts with the current tab in its middle. It is set
        # through scrollLeft, not scrollIntoView, which would also move where the Tab key starts (it skips the tabs before).
        for template, (root, _) in self.PAGES.items():
            got = run_page(template, site_data(), 'console.log(JSON.stringify([FAKE.els.nav.queried, FAKE.els.nav.scrollLeft]));', root=root)
            self.assertEqual(got, ['[aria-current="page"]', 400 - (300 - 60) / 2])
        self.assertNotIn("scrollIntoView", read_src("shared.js").replace("// Not scrollIntoView", ""))

    def test_asset_urls_carry_a_content_version(self):
        with tempfile.TemporaryDirectory() as here, tempfile.TemporaryDirectory() as out:
            for name in [t for t, _, _ in g.SITE_PAGES] + list(g.ASSETS):
                shutil.copyfile(os.path.join(g.PAGES_DIR, name), os.path.join(here, name))
            versions = []
            for extra in ("", "\n/* changed */\n"):
                with open(os.path.join(here, "shared.js"), "a", encoding="utf-8") as f:
                    f.write(extra)
                with mock.patch.object(g, "PAGES_DIR", here):
                    g.write_site(out, site_data())
                v = {}
                for name in g.ASSETS:
                    with open(os.path.join(out, "assets", name), "rb") as f:
                        v[name] = hashlib.sha256(f.read()).hexdigest()[:10]
                for _, path, _ in g.SITE_PAGES:
                    with open(os.path.join(out, path), encoding="utf-8") as f:
                        page = f.read()
                    for name in g.ASSETS:
                        refs = re.findall(rf'assets/{re.escape(name)}(\?v=\w+)?"', page)
                        self.assertEqual(refs, [f"?v={v[name]}"], (path, name))  # the current version, once
                versions.append(v)
            self.assertNotEqual(versions[0]["shared.js"], versions[1]["shared.js"])
            self.assertEqual(versions[0]["shared.css"], versions[1]["shared.css"])

    def test_version_needs_exactly_one_reference(self):
        with self.assertRaises(RuntimeError):
            g.version_assets('<script src="assets/shared.js"></script>', {"shared.css": "x"})
        # A PR title naming the asset cannot add a reference: versioning runs on the template, before the data.
        page = g.render(g.version_assets(read_src("main.html"), g.asset_versions()),
                        {"repo": 'assets/shared.js"', "summary": {}})
        self.assertEqual(page.count("assets/shared.js?v="), 1)


class RenderTest(unittest.TestCase):
    """render(): the data goes into the template's one placeholder, and a PR title cannot break out of it."""

    TEMPLATE = "<html><script>const DATA = /*__DATA__*/null;</script></html>"

    def test_hostile_title_cannot_touch_script_block(self):
        hostile = 'fix `<!--<script>` and </script><img src=x onerror=alert(1)> "\'`${x}`'
        page = g.render(self.TEMPLATE, {"prs": [{"title": hostile}]})
        inner = page[page.index("<script>") + 8:page.rindex("</script>")]
        self.assertNotIn("<", inner)
        self.assertEqual(page.count("</script>"), 1)
        blob = re.search(r"const DATA = (.*);</script>", page).group(1)
        self.assertEqual(json.loads(blob)["prs"][0]["title"], hostile)

    def test_placeholder_must_appear_once(self):
        for t in ("<script></script>", self.TEMPLATE.replace("null;", "null;/*__DATA__*/null;")):
            with self.assertRaises(RuntimeError):
                g.render(t, {})

    def test_real_template_has_one_placeholder(self):
        for template, _, _ in g.SITE_PAGES:
            self.assertEqual(read_src(template).count(g.PLACEHOLDER), 1, template)


class IndependenceTest(unittest.TestCase):
    """generate.py reads no issue (the triage board of issue #1346 is not a source)."""

    def test_no_issue_reads(self):
        src = read_src("generate.py", "generator")
        self.assertNotIn("/issues", src)  # no REST read of an issue
        self.assertNotIn("issue(", src)    # no GraphQL read of an issue
        self.assertNotIn("1346", src)


class WhereThingsAreTest(unittest.TestCase):
    """docs/overview.md's "Where things are" table names only functions, constants, page names and test classes that exist."""

    def test_names_exist(self):
        guide = read_src("overview.md", "docs").split("## Where things are")[1].split("\n## ")[0]
        pages = "".join(read_src(n) for n in ("shared.js", "main.html", "reviewers.html", "authors.html", "backports.html"))
        names = set(re.findall(r"`([A-Za-z_][\w.]*)(?:\(\))?`", guide))
        self.assertTrue(names)
        for name in sorted(names):
            if name.startswith("test_"):
                module, _, cls = name.partition(".")
                self.assertTrue(hasattr(importlib.import_module(module), cls or "__name__"), name)
            elif name.endswith((".py", ".html", ".js")) or name.startswith("#") or name in ("tests", "file.Class"):
                continue
            else:
                self.assertTrue(hasattr(g, name) or hasattr(bp, name) or re.search(rf"\b{name}\b", pages), name)


class NeedsNodeTest(unittest.TestCase):
    """needs_node: run with node; without it, fail on GitHub Actions and skip elsewhere."""

    def outcome(self, node, actions):
        env = {k: v for k, v in os.environ.items() if k != "GITHUB_ACTIONS"}
        if actions:
            env["GITHUB_ACTIONS"] = "true"
        with mock.patch.object(shutil, "which", return_value="/usr/bin/node" if node else None), \
                mock.patch.dict(os.environ, env, clear=True):
            case = type("Probe", (unittest.TestCase,), {"test_it": needs_node(lambda self: None)})("test_it")
        result = unittest.TestResult()
        case.run(result)
        return len(result.failures) + len(result.errors), len(result.skipped), result.testsRun

    def test_switch(self):
        self.assertEqual(self.outcome(node=True, actions=True), (0, 0, 1))
        self.assertEqual(self.outcome(node=True, actions=False), (0, 0, 1))
        self.assertEqual(self.outcome(node=False, actions=True), (1, 0, 1))
        self.assertEqual(self.outcome(node=False, actions=False), (0, 1, 1))


if __name__ == "__main__":
    unittest.main()
