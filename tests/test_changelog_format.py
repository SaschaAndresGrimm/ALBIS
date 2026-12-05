"""Hold CHANGELOG.md to the Keep a Changelog layout it claims to follow.

Two things had drifted without anything failing: three versions (0.10.0 to
0.10.2) had a section but no compare link at the bottom, and 0.8.11 had a link
but no section. Older sections also grew headings of their own (Notes,
Documentation) that Keep a Changelog does not have; those stay as history, but
new entries use the six standard ones.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHANGELOG = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")

SECTION = re.compile(r"^## \[([^\]]+)\]", re.MULTILINE)
LINK = re.compile(r"^\[([^\]]+)\]: https://", re.MULTILINE)
STANDARD_HEADINGS = {"Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"}


def _unreleased_body() -> str:
    start = CHANGELOG.index("## [Unreleased]")
    following = SECTION.search(CHANGELOG, start + 1)
    return CHANGELOG[start : following.start() if following else len(CHANGELOG)]


def test_every_section_has_a_link_and_every_link_a_section() -> None:
    sections = SECTION.findall(CHANGELOG)
    links = LINK.findall(CHANGELOG)
    assert len(sections) == len(set(sections)), "a version has two sections"
    assert len(links) == len(set(links)), "a version has two links"
    assert set(sections) - set(links) == set(), "sections without a link"
    assert set(links) - set(sections) == set(), "links without a section"


def test_links_are_in_the_same_order_as_the_sections() -> None:
    assert LINK.findall(CHANGELOG) == SECTION.findall(CHANGELOG)


def test_unreleased_uses_only_the_keep_a_changelog_headings() -> None:
    headings = set(re.findall(r"^### (.+)$", _unreleased_body(), re.MULTILINE))
    assert headings <= STANDARD_HEADINGS, headings - STANDARD_HEADINGS
