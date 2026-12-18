# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

"""Tests for convert_dump.py — run: python -m unittest test_convert_dump (in this directory)."""

import tempfile
import unittest
from pathlib import Path

import convert_dump

NS = "http://www.mediawiki.org/xml/export-0.11/"

SAMPLE = f"""<mediawiki xmlns="{NS}">
  <page><title>IDIC</title><ns>0</ns><id>1</id>
    <revision><text>{{{{sidebar symbol
| image = IDIC.jpg
| type = Philosophy
| origin = [[Vulcan]]
}}}}
'''IDIC''', an acronym for '''Infinite Diversity in Infinite Combinations''', was the
basis of [[Vulcan]] philosophy.&lt;ref&gt;TOS: "Is There in Truth No Beauty?"&lt;/ref&gt;
[[File:IDIC pin.jpg|thumb|An IDIC pin]]

== History ==
[[Surak]] taught the principles of IDIC.

=== Symbol ===
The symbol is a circle and a triangle.
[[Category:Vulcan philosophy]]
[[de:IDIC]]</text></revision></page>
  <page><title>Infinite Diversity in Infinite Combinations</title><ns>0</ns><redirect title="IDIC"/>
    <revision><text>#REDIRECT [[IDIC]]</text></revision></page>
  <page><title>Talk:IDIC</title><ns>1</ns>
    <revision><text>Discussion about the article, long enough to be kept if it were an article.</text></revision></page>
  <page><title>AC/DC 1/2</title><ns>0</ns>
    <revision><text>A page whose title has slashes, which must become a safe file name.</text></revision></page>
  <page><title>Stub</title><ns>0</ns><revision><text>Tiny.</text></revision></page>
</mediawiki>"""


class ConvertDumpTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.dump = self.root / "pages_current.xml"
        self.dump.write_text(SAMPLE, encoding="utf-8")
        self.out = self.root / "staging" / "memory-alpha"

    def tearDown(self):
        self.tmp.cleanup()

    def test_article_rendering(self):
        stats = convert_dump.convert(self.dump, self.out)
        md = (self.out / "IDIC.md").read_text(encoding="utf-8")
        self.assertTrue(md.startswith("# IDIC\n"))
        # infobox facts kept as Field: value, image params dropped
        self.assertIn("type: Philosophy", md)
        self.assertIn("origin: Vulcan", md)
        self.assertNotIn("IDIC.jpg", md)
        # prose, links reduced to text, headings as Markdown
        self.assertIn("Infinite Diversity in Infinite Combinations", md)
        self.assertIn("## History", md)
        self.assertIn("### Symbol", md)
        self.assertIn("Surak taught", md)
        # refs, file/category/interlanguage links and template markup removed
        for junk in ("ref>", "Is There in Truth", "IDIC pin", "Category", "de:", "{{", "[[", "'''"):
            self.assertNotIn(junk, md)
        self.assertEqual(stats["articles"], 2)  # IDIC and AC/DC 1/2

    def test_skips_redirects_other_namespaces_and_stubs(self):
        stats = convert_dump.convert(self.dump, self.out)
        names = sorted(p.name for p in self.out.glob("*.md"))
        self.assertEqual(names, ["AC_DC 1_2.md", "IDIC.md"])
        self.assertEqual(stats["skipped"], 3)  # redirect, Talk page, stub

    def test_rerun_rewrites_only_changed_files(self):
        convert_dump.convert(self.dump, self.out)
        again = convert_dump.convert(self.dump, self.out)
        self.assertEqual((again["written"], again["unchanged"]), (0, 2))

    def test_prune_removes_articles_missing_from_dump(self):
        self.out.mkdir(parents=True)
        (self.out / "Deleted_page.md").write_text("# Deleted page\n", encoding="utf-8")
        stats = convert_dump.convert(self.dump, self.out, prune=True)
        self.assertEqual(stats["pruned"], 1)
        self.assertFalse((self.out / "Deleted_page.md").exists())

    def test_long_titles_get_a_bounded_unique_stem(self):
        a, b = "x" * 400 + "a", "x" * 400 + "b"
        sa, sb = convert_dump.file_stem(a), convert_dump.file_stem(b)
        self.assertLessEqual(len(sa.encode("utf-8")), convert_dump.MAX_STEM)
        self.assertNotEqual(sa, sb)

    def test_limit_stops_early(self):
        stats = convert_dump.convert(self.dump, self.out, limit=1)
        self.assertEqual(stats["articles"], 1)


INLINE = f"""<mediawiki xmlns="{NS}">
  <page><title>Miranda Jones</title><ns>0</ns><revision><text>{{{{realworld}}}}
At a dinner aboard the {{{{USS|Enterprise|NCC-1701}}}}, Spock wore an IDIC. ({{{{TOS|Is There in Truth No Beauty?}}}})
It happened on {{{{d|7|May|1968}}}} near {{{{dis|Vulcan|planet}}}}, a {{{{class|Constitution}}}} visit.
{{{{bginfo|The pin was added at Gene Roddenberry's request.}}}}
Later seen in {{{{TNG|Sarek|Unification I}}}}.{{{{el|http://example.com/x}}}}</text></revision></page>
  <page><title>VISOR</title><ns>0</ns><revision><text>The VISOR was a device worn by Geordi La Forge.</text></revision></page>
  <page><title>Visor</title><ns>0</ns><revision><text>A visor is any shade worn over the eyes, a disambiguation-ish page.</text></revision></page>
</mediawiki>"""


class InlineTemplateAndCollisionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.dump = root / "dump.xml"
        self.dump.write_text(INLINE, encoding="utf-8")
        self.out = root / "out"
        self.stats = convert_dump.convert(self.dump, self.out)

    def tearDown(self):
        self.tmp.cleanup()

    def test_inline_templates_become_text(self):
        md = (self.out / "Miranda Jones.md").read_text(encoding="utf-8")
        self.assertIn("aboard the USS Enterprise (NCC-1701), Spock", md)
        self.assertIn("(TOS: Is There in Truth No Beauty?)", md)
        self.assertIn("on 7 May 1968 near Vulcan, a Constitution class visit", md)
        self.assertIn("The pin was added at Gene Roddenberry's request.", md)
        self.assertIn("TNG: Sarek, Unification I", md)
        for junk in ("realworld", "example.com", "{{", "()", " ,"):
            self.assertNotIn(junk, md)

    def test_titles_differing_only_in_case_both_survive(self):
        names = sorted(p.name for p in self.out.glob("*.md"))
        self.assertEqual(len(names), 3)
        self.assertIn("VISOR.md", names)
        self.assertTrue(any(n.startswith("Visor-") for n in names), names)
        self.assertEqual(self.stats["renamed"], 1)


REFS = f"""<mediawiki xmlns="{NS}">
  <page><title>Han Solo</title><ns>0</ns><revision><text>{{{{Character
|option1=34 ABY
|birth=32 BBY, [[Corellia]]&lt;ref&gt;{{{{Cite|Star Wars: Timelines}}}}&lt;/ref&gt;
|eyes=Hazel-green&lt;ref name="a"&gt;Novelization&lt;/ref&gt;
|NameRef=Revealed in Episode IV
|Clones=
* [[Kaine]] (clone){{{{r|Web of Spider-Man Vol 1 119}}}}
* [[Ben Reilly]] (clone)
}}}}
'''Han Solo''' was a smuggler from Corellia.

==={{{{anchor|Early}}}}Early life===
Han grew up on Corellia.</text></revision></page>
</mediawiki>"""


class CitationAndHeadingTest(unittest.TestCase):
    def test_refs_meta_fields_and_heading_markup_are_removed(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "dump.xml").write_text(REFS, encoding="utf-8")
            convert_dump.convert(root / "dump.xml", root / "out")
            md = (root / "out" / "Han Solo.md").read_text(encoding="utf-8")
        self.assertIn("birth: 32 BBY, Corellia\n", md)
        self.assertIn("eyes: Hazel-green\n", md)
        self.assertIn("### Early life", md)
        self.assertIn("Clones: Kaine (clone); Ben Reilly (clone)\n", md)
        for junk in ("Timelines", "Novelization", "NameRef", "option1", "anchor", "{{", "Web of"):
            self.assertNotIn(junk, md)


class SevenZipDumpTest(unittest.TestCase):
    def test_7z_dump_is_extracted_streamed_and_cleaned_up(self):
        import py7zr

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "pages_current.xml").write_text(SAMPLE, encoding="utf-8")
            with py7zr.SevenZipFile(root / "dump.7z", "w") as archive:
                archive.write(root / "pages_current.xml", "pages_current.xml")
            stats = convert_dump.convert(root / "dump.7z", root / "out")
            self.assertEqual(stats["articles"], 2)
            self.assertTrue((root / "out" / "IDIC.md").is_file())
            # extracted next to the dump (not the system temp dir), then removed
            self.assertEqual(list(root.glob("wikidump-*")), [], "temp extraction dir must be removed")


if __name__ == "__main__":
    unittest.main()
