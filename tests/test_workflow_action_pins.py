"""Every GitHub Action the workflows use is pinned to a full commit SHA.

A tag such as ``azure/login@v3`` can be moved by whoever controls the action's
repository, and the next run then executes the new code with that job's
token, OIDC identity and secrets. The release jobs sign the Windows build,
push to GHCR and publish release assets, so a moved tag there could ship a
tampered build under the ALBIS name. A commit SHA cannot be moved.

The trailing ``# vX.Y.Z`` comment is what Dependabot reads and rewrites when
it bumps the SHA, and what a reviewer reads; it must name a full version.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

WORKFLOW_DIR = Path(__file__).resolve().parents[1] / ".github" / "workflows"
WORKFLOWS = sorted(WORKFLOW_DIR.glob("*.yml")) + sorted(WORKFLOW_DIR.glob("*.yaml"))

USES = re.compile(r"^\s*(?:-\s*)?uses:\s*(?P<ref>\S+)(?P<rest>.*)$")
PINNED = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")
VERSION_COMMENT = re.compile(r"^\s+#\s+v\d+\.\d+\.\d+\s*$")


def _uses_lines(path: Path) -> list[tuple[int, str, str]]:
    found = []
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        match = USES.match(line)
        if match:
            found.append((number, match["ref"], match["rest"]))
    return found


def test_there_are_workflows_to_check():
    assert WORKFLOWS
    assert any(_uses_lines(path) for path in WORKFLOWS)


@pytest.mark.parametrize("workflow", WORKFLOWS, ids=lambda p: p.name)
def test_actions_are_pinned_to_a_commit_sha(workflow: Path):
    offenders = []
    for number, ref, rest in _uses_lines(workflow):
        # Local actions (./path) and docker:// images are not tag pins.
        if ref.startswith(("./", "docker://")):
            continue
        if not PINNED.match(ref) or not VERSION_COMMENT.match(rest):
            offenders.append(f"{workflow.name}:{number}: {ref}{rest}")
    assert not offenders, "Pin actions as owner/repo@<40-char SHA> # vX.Y.Z:\n" + "\n".join(
        offenders
    )
