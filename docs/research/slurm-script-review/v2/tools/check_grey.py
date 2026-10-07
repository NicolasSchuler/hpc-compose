#!/usr/bin/env python3
"""Validate S6 grey-extraction output against its source items.

Usage: check_grey.py SOURCE.jsonl OUTPUT.jsonl
SOURCE lines carry a "gid" plus text fields (G3: question/answers; pages: "text").
Checks one output line per source item, codes, and verbatim quotes (same normalization as check_cards.py).
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from check_cards import check_instance, normalize  # noqa: E402


def source_text(item):
    parts = [item.get("title", ""), item.get("question", ""), item.get("text", "")]
    parts += [a.get("text", "") for a in item.get("answers", [])]
    return normalize("\n".join(parts))


def main():
    sources = {json.loads(l)["gid"]: json.loads(l) for l in Path(sys.argv[1]).read_text().splitlines()}
    outputs = [json.loads(l) for l in Path(sys.argv[2]).read_text().splitlines()]
    errors, instances = [], 0
    if [o["gid"] for o in outputs] != list(sources):
        errors.append("output gids do not match source items one to one, in order")
    for out in outputs:
        corpus = source_text(sources.get(out["gid"], {}))
        for instance in out.get("instances", []):
            instances += 1
            check_instance(instance, corpus, errors, f"{out['gid']}:{instance.get('instance_id')}")
    relevant = sum(1 for o in outputs if o.get("relevant"))
    print(f"{sys.argv[2]}: {len(outputs)} items, {relevant} relevant, {instances} instances, "
          f"{'ok' if not errors else str(len(errors)) + ' error(s)'}")
    for error in errors:
        print(f"  - {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
