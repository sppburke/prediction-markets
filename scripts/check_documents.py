#!/usr/bin/env python3
"""Checks AGENTS.md, the documents and the skills: every file they name exists, and every skill can be loaded."""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILLS = ROOT / ".agents/skills"
DOCUMENTS = [ROOT / "README.md", ROOT / "AGENTS.md", *ROOT.glob("docs/**/*.md"), *ROOT.glob("research/**/*.md"),
             *ROOT.glob("strategies/**/*.md"), *ROOT.glob("site/*.md"), *ROOT.glob("site/deploy/*.md"),
             *SKILLS.glob("**/*.md")]
# A path starts with a top-level folder of the repository, in the text or in a command. Not checked:
# placeholders (<name>), shell variables, and what programs write under data/. Legacy roots (`crates`,
# `deploy`) stay listed so stale references fail immediately.
NAMED = re.compile(r"(?<![\w./~}>-])(?<!\]\()(?:\./)?((?:\.agents|\.claude|\.github|crates|deploy|docs|platform|research|scripts|site|smoke-test|strategies|third_party|venues)"
                   r"/[\w./*@\[\]-]*)(?![\w<$({])")
LINKED = re.compile(r"\]\((?!https?:|mailto:|#)([^)\s#]+)")


def missing_files(document):
    text = document.read_text(encoding="utf-8")
    named = {(ROOT, path) for path in NAMED.findall(text)} | {(document.parent, path) for path in LINKED.findall(text)}
    for base, path in sorted(named, key=lambda item: item[1]):
        file = path.rstrip("./")
        if not (base / file).exists() and not any(base.glob(file)):
            yield f"{document.relative_to(ROOT)} names {path}, which does not exist"


TOOL_NAMES = re.compile(r"\b(?:claude|codex|multicodex|cursor|windsurf|antigravity|copilot)\b", re.I)


def skill_problems(folder):
    """The part of the format that agents need to find a skill: https://agentskills.io/specification"""
    skill = folder / "SKILL.md"
    raw = skill.read_text(encoding="utf-8") if skill.is_file() else ""
    header = re.match(r"---\n(.*?)\n---\n", raw, re.S)
    fields = dict(re.findall(r"^(\w+):((?:.*)(?:\n[ \t]+.*)*)", header[1], re.M)) if header else {}
    description = " ".join(fields.get("description", "").split())
    if fields.get("name", "").strip() != folder.name or not 20 <= len(description) <= 1000:
        yield f"{skill.relative_to(ROOT)} needs a header with its folder's name and a description of 20 to 1,000 characters"
    for md in sorted(folder.glob("**/*.md")):
        m = TOOL_NAMES.search(md.read_text(encoding="utf-8"))
        if m:
            yield f"{md.relative_to(ROOT)} names tool {m.group(0)!r}; keep skills tool-neutral"


problems = [problem for document in DOCUMENTS for problem in missing_files(document)]
problems += [problem for folder in SKILLS.iterdir() for problem in skill_problems(folder)]
print("\n".join(problems) or f"OK: {len(DOCUMENTS)} documents name only files that exist; {len(list(SKILLS.iterdir()))} skills load")
sys.exit(bool(problems))
