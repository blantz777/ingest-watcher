#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) 2026 Brian Lantz

"""Convert a Fandom/MediaWiki XML dump into one Markdown file per article for ingest-watcher.

Replaces the HTTrack wiki mirrors (Fandom started answering the crawler with 403s, and the
3-link-deep crawl only ever reached part of each wiki). A "current pages" dump from the wiki's
Special:Statistics page has every article, with no site navigation and no query-string variants.

Usage:
    convert_dump.py DUMP OUT_DIR [--source NAME] [--prune] [--limit N]

DUMP is the dump file: ``*.xml``, or ``*.7z`` / ``*.bz2`` / ``*.gz`` (decompressed on the fly;
``.7z`` needs the ``py7zr`` package). OUT_DIR is the wiki's staging directory, e.g.
``~/ingest/staging/memory-alpha`` — the top-level staging directory name becomes the chunks'
``source`` in Qdrant.

Output: ``OUT_DIR/<Title>.md`` per article (namespace 0, not a redirect), starting with
``# Title``, then "Field: value" lines from infobox-style templates, then the article text with
headings as Markdown. A file is only rewritten when its content changed, so re-running on a newer
dump makes ingest-watcher re-ingest just the changed articles. ``--prune`` deletes ``*.md`` files
in OUT_DIR whose article is no longer in the dump (ingest-watcher drops their chunks).

Requires: mwparserfromhell (and py7zr for .7z dumps) — see requirements.txt.
"""

import argparse
import bz2
import gzip
import hashlib
import re
import signal
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import mwparserfromhell

# Templates whose parameters are facts worth keeping as "Field: value" lines. Fandom wikis name
# their infoboxes differently: Memory Alpha uses "sidebar ...", Wookieepedia "... infobox"/"Character",
# Marvel "Marvel Database:... Template", Arrowverse "... infobox".
INFOBOX_RE = re.compile(r"(infobox|sidebar|^character$|database:.*template)", re.IGNORECASE)
# Inline templates are rendered as text rather than dropped (dropping them left holes such as
# "aboard the , Doctor ..." where {{USS|Enterprise}} was). Series codes become "TNG: Title", ship
# prefixes "USS Name (registry)"; prose templates keep their text even on a line of their own;
# DROP_TEMPLATES (links, banners, maintenance) and any template with named parameters are removed.
SERIES = {"TOS", "TAS", "TNG", "DS9", "VOY", "ENT", "DIS", "PIC", "LD", "PRO", "SNW", "SFA",
          "TOS-R", "ST", "TCW", "TBB", "SWR", "REB", "RES", "MAND", "BOBF", "KENOBI", "ANDOR", "ACOL"}
SHIP_PREFIXES = {"USS", "ISS", "IKS", "IRW", "RIS", "SS", "ECS", "HMS", "NX", "CSS"}
PROSE_TEMPLATES = {"bginfo", "aquote", "quote", "pquote", "c", "q", "pull quote"}
DROP_TEMPLATES = {"el", "youtube", "wikipedia", "stowiki", "multiple", "nir", "mbeta", "pdf",
                  "disambiguation", "mirror disambiguation", "realworld", "top", "eras", "title",
                  "stub", "cleanup", "spoiler", "reflist", "clear", "toc", "interlang", "imdb",
                  "facebook", "twitter", "instagram", "memoryalpha", "wookieepedia", "ma",
                  "external", "citation", "cite web", "cite book", "ref", "sfn", "nowrap",
                  "anchor", "cite", "r"}  # {{r|...}}: Marvel Database's issue citation
HEADING_RE = re.compile(r"^(={2,6})\s*(.+?)\s*\1\s*$", re.MULTILINE)
# Links to these namespaces carry no prose (images, categories, interlanguage links).
DROP_LINK_RE = re.compile(r"^\s*:?\s*(file|image|category|[a-z]{2,3}(-[a-z]+)?)\s*:", re.IGNORECASE)
MAX_STEM = 180


def open_dump(path):
    """Returns a binary stream of the dump's XML, decompressing by file extension."""
    name = path.name.lower()
    if name.endswith(".7z"):
        import py7zr  # optional dependency, only for .7z dumps

        # Extract to a temp file and stream it: a large wiki's XML is many GB uncompressed, too
        # big to hold in memory. The temp dir sits next to the dump (on mini3 that is the big
        # /Volumes/Shuttle drive, not the small system disk) and is removed when the stream closes.
        tmp = tempfile.TemporaryDirectory(prefix="wikidump-", dir=path.parent)
        with py7zr.SevenZipFile(path, mode="r") as archive:
            members = [n for n in archive.getnames() if n.lower().endswith(".xml")]
            if not members:
                tmp.cleanup()
                sys.exit(f"{path}: no .xml file inside the archive")
            archive.extract(path=tmp.name, targets=[members[0]])
        stream = open(Path(tmp.name) / members[0], "rb")
        return _ClosingStream(stream, tmp)
    if name.endswith(".bz2"):
        return bz2.open(path, "rb")
    if name.endswith(".gz"):
        return gzip.open(path, "rb")
    return open(path, "rb")


class _ClosingStream:
    """A file stream that also deletes its temp extraction directory when closed."""

    def __init__(self, stream, tmp):
        self._stream, self._tmp = stream, tmp

    def read(self, *args):
        return self._stream.read(*args)

    def close(self):
        self._stream.close()
        self._tmp.cleanup()


def local(tag):
    """Strips the MediaWiki export namespace from an element tag."""
    return tag.rsplit("}", 1)[-1]


def iter_pages(stream):
    """Yields (title, ns, is_redirect, wikitext) per <page>, streaming and freeing memory."""
    for _, elem in ET.iterparse(stream, events=("end",)):
        if local(elem.tag) != "page":
            continue
        title, ns, redirect, text = None, None, False, ""
        for child in elem:
            tag = local(child.tag)
            if tag == "title":
                title = child.text or ""
            elif tag == "ns":
                ns = int(child.text or 0)
            elif tag == "redirect":
                redirect = True
            elif tag == "revision":
                for rev in child:
                    if local(rev.tag) == "text":
                        text = rev.text or ""
        yield title, ns, redirect, text
        elem.clear()


def clean(wikicode_text):
    """Wiki markup -> plain text, with links reduced to their visible text."""
    code = mwparserfromhell.parse(wikicode_text)
    drop_non_prose_tags(code)
    for link in code.filter_wikilinks(recursive=False):
        if DROP_LINK_RE.match(str(link.title)):
            try:
                code.remove(link)
            except ValueError:
                pass
    render_templates(code)
    text = code.strip_code(normalize=True, collapse=True)
    text = re.sub(r"\(\s*[,;]?\s*\)", "", text)  # parens emptied by dropped citations
    text = re.sub(r"[ \t]+([,.;:!?])", r"\1", text)
    return re.sub(r"[ \t]{2,}", " ", text).strip()


def drop_non_prose_tags(code):
    """Removes citations and galleries (in infobox values too, where Wookieepedia and Marvel put
    their <ref>s; left in, the cited title was glued onto the value)."""
    for tag in code.filter_tags(recursive=True):
        if str(tag.tag).lower() in ("ref", "gallery", "references"):
            try:
                code.remove(tag)
            except ValueError:
                pass


def render_template(tpl, standalone):
    """Text a template should become in prose, or "" to drop it."""
    name = str(tpl.name).strip()
    lname = name.lower()
    if lname in DROP_TEMPLATES or INFOBOX_RE.search(name):
        return ""
    if name == "'":
        return "'"
    positional = [p for p in tpl.params if not p.showkey]
    texts = [t for t in (clean(str(p.value)) for p in positional) if t]
    if lname in PROSE_TEMPLATES:
        if not texts:
            return ""
        return f"({texts[0]})" if lname == "c" else texts[0]
    if standalone or any(p.showkey for p in tpl.params) or not texts:
        return ""
    # Case-sensitive: Memory Alpha's {{DIS|...}} is a Discovery citation, {{dis|...}} a
    # disambiguated link.
    if name in SERIES:
        return f"{name}: " + ", ".join(texts)
    if name in SHIP_PREFIXES:
        return f"{name} {texts[0]}" + (f" ({texts[1]})" if len(texts) > 1 else "")
    if lname == "e":
        return f'"{texts[0]}"'
    if lname == "class":
        return f"{texts[0]} class"
    if lname in ("film", "movie"):
        return f"Star Trek film {texts[0]}"
    if lname in ("dis", "s", "w", "l"):
        return texts[0]
    return " ".join(texts)


def render_templates(code):
    """Replaces each top-level template in `code` with its rendered text (in place)."""
    nodes = code.nodes
    for i in range(len(nodes) - 1, -1, -1):
        node = nodes[i]
        if not isinstance(node, mwparserfromhell.nodes.Template):
            continue
        before = str(nodes[i - 1]) if i > 0 else "\n"
        after = str(nodes[i + 1]) if i + 1 < len(nodes) else "\n"
        standalone = before.endswith("\n") and after.startswith("\n")
        code.replace(node, render_template(node, standalone))


def infobox_lines(code):
    """'Field: value' lines from infobox-style templates (the first one found per page)."""
    for tpl in code.filter_templates(recursive=False):
        if not INFOBOX_RE.search(str(tpl.name).strip()):
            continue
        lines = []
        for param in tpl.params:
            key = str(param.name).strip()
            lkey = key.lower()
            # images, citation-only fields (Marvel's "NameRef", "CurrentAliasRef", ...) and
            # Wookieepedia's era switches (option1..3) carry no facts
            if (not key or key.isdigit() or lkey in ("image", "imagecap", "caption", "image2")
                    or lkey.endswith("ref") or re.fullmatch(r"option\d+", lkey)):
                continue
            # List-valued fields ("* Kaine (clone)\n* Ben Reilly (clone)") are split on their bullet
            # lines before cleaning (cleaning drops line-start bullets) and joined with "; ".
            items = re.split(r"(?:^|\n)\s*[*#]+\s*", str(param.value))
            value = "; ".join(t for t in (re.sub(r"\s+", " ", clean(i)).strip() for i in items) if t)
            if value:
                lines.append(f"{key.replace('_', ' ')}: {value}")
        if lines:
            return lines
    return []


def to_markdown(title, wikitext):
    """Renders one article as Markdown: title, infobox facts, then body text with headings."""
    code = mwparserfromhell.parse(wikitext)
    facts = infobox_lines(code)
    drop_non_prose_tags(code)
    render_templates(code)  # infoboxes/navboxes dropped, inline templates become text
    body = HEADING_RE.sub(lambda m: "#" * len(m.group(1)) + " " + m.group(2), str(code))
    out = [f"# {title}", ""]
    if facts:
        out += facts + [""]
    paragraphs = []
    for block in re.split(r"\n\s*\n", body):
        text = block if block.lstrip().startswith("#") else clean(block)
        if block.lstrip().startswith("#"):
            text = block.strip().split("\n", 1)
            hashes, _, title_text = text[0].strip().partition(" ")
            heading = f"{hashes} {clean(title_text)}"  # {{anchor|...}} etc. inside headings
            rest = clean(text[1]) if len(text) > 1 else ""
            text = heading + ("\n" + rest if rest else "")
        if text.strip():
            paragraphs.append(text.strip())
    out += ["\n\n".join(paragraphs)]
    return "\n".join(out).strip() + "\n"


def file_stem(title):
    """Filesystem-safe, stable file name for an article title."""
    stem = re.sub(r"[/\\:*?\"<>|\x00-\x1f]", "_", title).strip(". ") or "_"
    if len(stem.encode("utf-8")) > MAX_STEM:
        digest = hashlib.sha1(title.encode("utf-8")).hexdigest()[:10]
        stem = stem.encode("utf-8")[: MAX_STEM - 11].decode("utf-8", "ignore") + "-" + digest
    return stem


def convert(dump, out_dir, prune=False, limit=None, min_chars=40):
    """Writes changed articles to out_dir; returns a stats dict."""
    out_dir.mkdir(parents=True, exist_ok=True)
    stats = {"articles": 0, "written": 0, "unchanged": 0, "skipped": 0, "pruned": 0, "renamed": 0}
    seen = set()
    stems = {}  # case-folded stem -> title; macOS filesystems ignore case
    stream = open_dump(dump)
    try:
        for title, ns, redirect, text in iter_pages(stream):
            if ns != 0 or redirect or not title:
                stats["skipped"] += 1
                continue
            md = to_markdown(title, text)
            if len(md) - len(title) < min_chars:
                stats["skipped"] += 1
                continue
            stats["articles"] += 1
            stem = file_stem(title)
            owner = stems.setdefault(stem.casefold(), title)
            if owner != title:
                # "VISOR" vs "Visor", "A/B" vs "A_B": same file on a case-insensitive filesystem
                stem = f"{stem}-{hashlib.sha1(title.encode('utf-8')).hexdigest()[:8]}"
                stats["renamed"] += 1
            path = out_dir / (stem + ".md")
            seen.add(path.name)
            if path.is_file() and path.read_text(encoding="utf-8") == md:
                stats["unchanged"] += 1
            else:
                path.write_text(md, encoding="utf-8")
                stats["written"] += 1
            if limit and stats["articles"] >= limit:
                break
    finally:
        if hasattr(stream, "close"):
            stream.close()
    if prune and not limit:
        for old in out_dir.glob("*.md"):
            if old.name not in seen:
                old.unlink()
                stats["pruned"] += 1
    return stats


def main(argv=None):
    # A SIGTERM (e.g. FetchService's timeout kill) becomes a normal exit, so the finally blocks run
    # and a .7z dump's multi-GB temp extraction is deleted instead of left behind.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("dump", type=Path, help="dump file (.xml, .7z, .bz2, .gz)")
    parser.add_argument("out_dir", type=Path, help="wiki staging directory, e.g. staging/memory-alpha")
    parser.add_argument("--prune", action="store_true", help="delete .md files no longer in the dump")
    parser.add_argument("--limit", type=int, help="stop after N articles (for testing; disables --prune)")
    args = parser.parse_args(argv)
    stats = convert(args.dump, args.out_dir.expanduser(), prune=args.prune, limit=args.limit)
    print(" ".join(f"{k}={v}" for k, v in stats.items()))


if __name__ == "__main__":
    main()
