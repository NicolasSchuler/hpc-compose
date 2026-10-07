#!/usr/bin/env python3
"""Validate v2 review cards: JSON shape, codes, and verbatim quotes against the full text.

Usage: check_cards.py CARD.json [CARD.json ...]
Exit status 1 if any card has an error. Quote matching ignores case, whitespace,
hyphenation at line breaks, Markdown emphasis and common PDF ligatures.
"""
import json
import re
import sys
import unicodedata
from pathlib import Path

ELEMENTS = set("ABCDEFGHIJ")
CONSEQUENCES = {f"F{i}" for i in range(1, 9)}
EVIDENCE = {"measured", "observational", "mechanism", "advice", "problem-report", "tool-rule"}
STANCES = {"warns-against", "recommends", "reports-occurrence", "measures-effect", "counterexample"}
LIGATURES = {"ﬁ": "fi", "ﬂ": "fl", "ﬀ": "ff", "ﬃ": "ffi", "ﬄ": "ffl", "’": "'", "‘": "'", "“": '"', "”": '"', "–": "-", "—": "-"}


def normalize(text):
    text = unicodedata.normalize("NFKC", text)
    for old, new in LIGATURES.items():
        text = text.replace(old, new)
    text = re.sub(r"(\w)-\s*\n\s*(\w)", r"\1\2", text)
    text = re.sub(r"[*_`#>|\\]", " ", text)
    return re.sub(r"\s+", " ", text).strip().lower()


def check_instance(instance, corpus, errors, label):
    quote = instance.get("quote") or ""
    if not quote:
        errors.append(f"{label}: empty quote")
    elif len(quote.split()) > 70:
        errors.append(f"{label}: quote longer than 60 words")
    elif normalize(quote) not in corpus:
        # Accept quotes split by an ellipsis if every fragment occurs.
        fragments = [f for f in re.split(r"\s*(?:\.\.\.|…)\s*", quote) if f.strip()]
        if not (len(fragments) > 1 and all(normalize(f) in corpus for f in fragments)):
            errors.append(f"{label}: quote not found verbatim: {quote[:80]!r}")
    if instance.get("element") not in ELEMENTS:
        errors.append(f"{label}: bad element {instance.get('element')!r}")
    bad = set(instance.get("consequences") or []) - CONSEQUENCES
    if bad or not instance.get("consequences"):
        errors.append(f"{label}: bad consequences {instance.get('consequences')!r}")
    if instance.get("consequence_basis", "stated") not in {"stated", "inferred"}:
        errors.append(f"{label}: bad consequence_basis {instance.get('consequence_basis')!r}")
    if instance.get("evidence_type") not in EVIDENCE:
        errors.append(f"{label}: bad evidence_type {instance.get('evidence_type')!r}")
    if instance.get("stance") not in STANCES:
        errors.append(f"{label}: bad stance {instance.get('stance')!r}")


def check(path):
    errors = []
    card = json.loads(Path(path).read_text())
    text_path = card.get("fulltext_path")
    if not text_path:
        sibling = Path(path).with_name(Path(path).name.replace(".s4.json", ".s3.json"))
        text_path = json.loads(sibling.read_text()).get("fulltext_path") if sibling.exists() else None
    if not text_path or not Path(text_path).expanduser().exists():
        return [f"{path}: full text not found ({text_path})"], 0
    corpus = normalize(Path(text_path).expanduser().read_text(errors="replace"))
    instances = card.get("instances", []) + card.get("added_instances", [])
    for instance in instances:
        check_instance(instance, corpus, errors, f"{path}:{instance.get('instance_id')}")
    if card.get("tier") not in {"A", "B", "C", "X"}:
        errors.append(f"{path}: bad tier {card.get('tier')!r}")
    if card.get("lines_read") and card.get("total_lines") and card["lines_read"] < card["total_lines"]:
        errors.append(f"{path}: incomplete reading {card['lines_read']}/{card['total_lines']}")
    return errors, len(instances)


def main():
    failed = False
    for path in sys.argv[1:]:
        errors, count = check(path)
        status = "ok" if not errors else f"{len(errors)} error(s)"
        print(f"{path}: {count} instances, {status}")
        for error in errors:
            print(f"  - {error}")
        failed |= bool(errors)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
