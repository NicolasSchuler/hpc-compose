#!/usr/bin/env python3
"""Detection assessment over the anti-pattern catalog (handoff-detection.md, step 1).

  assessment.py input <node>   prints the compact assessment input for one hierarchy category or group (e.g. M1.2):
                               per entry the catalog text, scope, conflict, tier, consequences, evidence profile,
                               S13 coverage class, proposal and boundary (long fields shortened; full text in
                               catalog.md), and its hierarchy group and secondary group
  assessment.py check          validates implementation/assessment.json and implementation/checks.json: every
                               assessed entry is a catalog entry in its hierarchy group, known classes and check ids,
                               the class rules (conflict or stated benign cases never `definite`), every check used
  assessment.py add            merges {"rows": [...], "checks": [...]} from stdin into assessment.json and
                               checks.json (by id; a later row or check replaces an earlier one), keeping catalog order
  assessment.py render         writes implementation/check-candidates.md: per-category summary of assessability and
                               one row per distinct check, grouped by hierarchy category

Assessability (per entry) and implementability (per check) are separate decisions. assessment.json holds one row per
entry ({id, group, assessability, check_id, also?, reason}); checks.json holds the distinct checks with their
implementability fields. Evidence and severity of a check are computed from its entries, never written by hand.
"""
import collections
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYN = ROOT / "synthesis"
IMPL = ROOT / "implementation"
CLASSES = ["prevented", "definite", "strong", "profile", "raw-only", "runtime", "not-safe"]
SAFE = {"prevented", "definite", "strong"}
KINDS = ["fix-defect", "render-change", "validation-error", "lint-warning", "preflight-profile", "preflight-live",
         "command-text", "runtime-advice", "docs"]
DECISIONS = ["now", "later", "no"]
SEVERITY = {"F1": "high", "F4": "high", "F8": "high", "F2": "medium", "F3": "medium", "F5": "medium",
            "F6": "low", "F7": "low"}


def load():
    entries = {e["id"]: e for e in json.loads((SYN / "antipatterns.json").read_text())}
    tree = json.loads((SYN / "hierarchy" / "tree.json").read_text())
    assignment = json.loads((SYN / "hierarchy" / "assignment.json").read_text())
    coverage = {}
    for path in sorted((SYN / "coverage").glob("*.jsonl")):
        for line in path.read_text().splitlines():
            row = json.loads(line)
            coverage[row["id"]] = row
    return entries, tree, assignment, coverage


def categories(tree):
    for root in tree["roots"]:
        for category in root["children"]:
            yield root, category


def node_of(tree, node_id):
    for root, category in categories(tree):
        if category["id"] == node_id:
            return category
        for group in category["children"]:
            if group["id"] == node_id:
                return {"id": category["id"], "name": category["name"], "description": category["description"],
                        "children": [group]}
    sys.exit(f"unknown category or group: {node_id}")


def short(text, limit=None):
    text = " ".join((text or "").split())
    return text if limit is None or len(text) <= limit else text[:limit].rsplit(" ", 1)[0] + " ..."


def input_for(node_id):
    entries, tree, assignment, coverage = load()
    node = node_of(tree, node_id)
    total = sum(len(g["members"]) for g in node["children"])
    out = [f"# {node['id']} {node['name']} ({total} entries)", short(node["description"]), ""]
    for group in node["children"]:
        out += [f"## {group['id']} {group['name']}: {short(group['description'])}", ""]
        for member in group["members"]:
            e, cov = entries["AP-" + member], coverage["AP-" + member]
            ev, cx = e["evidence"], e["counterexample_evidence"]
            flags = [e["detectability_tier"], e["scope"]] + (["CONFLICT"] if e["conflict"] else [])
            cls = cov["primary"] + (f"(+{','.join(cov['secondary'])})" if cov["secondary"] else "")
            counter = f" cx {cx['families']}" if cx["families"] else ""
            head = (f"{e['id']} [{' '.join(flags)} | {','.join(e['consequences'] or [])} | "
                    f"fam {ev['families']} ver {ev['verified_share']} prov {ev['provenance']}{counter}"
                    f" | cov {cls}] {short(e['name'])}")
            out.append(head)
            if "secondary" in assignment[e["id"]]:
                out.append(f"  also: {assignment[e['id']]['secondary']}")
            out.append(f"  symptom: {short(e['symptom'], 320)}")
            if short(e["benign_cases"]).lower() != "not stated":
                out.append(f"  benign: {short(e['benign_cases'], 320)}")
            out.append(f"  practice: {short(e['best_practice'], 220)}")
            out.append(f"  proposal: {short(cov['proposal'], 360)}")
            out.append(f"  boundary: {short(cov['boundary'], 300)}")
            if cov["primary"] in ("P", "L"):
                out.append("  refs: " + "; ".join(f"{r['kind']} {r['ref']}" for r in cov["evidence"]))
            out.append("")
    inbound = [(i, a["secondary"]) for i, a in sorted(assignment.items())
               if a.get("secondary", "").startswith(node["id"] + ".") or a.get("secondary") == node["id"]]
    if inbound:
        out.append("Cross-references into this node (assessed in their primary group): "
                   + ", ".join(f"{i} -> {g}" for i, g in inbound))
    print("\n".join(out))


def load_results():
    rows = json.loads((IMPL / "assessment.json").read_text()) if (IMPL / "assessment.json").exists() else []
    checks = json.loads((IMPL / "checks.json").read_text())["checks"] if (IMPL / "checks.json").exists() else []
    return rows, checks


def add():
    entries, _, assignment, _ = load()
    rows, checks = load_results()
    batch = json.loads(sys.stdin.read())
    by_row = {r["id"]: r for r in rows}
    for r in batch.get("rows", []):
        by_row[r["id"]] = {"id": r["id"], "group": r.get("group") or assignment[r["id"]]["group"],
                           **{k: v for k, v in r.items() if k not in ("id", "group")}}
    by_check = {c["id"]: c for c in checks}
    for c in batch.get("checks", []):
        by_check[c["id"]] = {**by_check.get(c["id"], {}), **c}
    IMPL.mkdir(exist_ok=True)
    order = {i: n for n, i in enumerate(entries)}
    (IMPL / "assessment.json").write_text(
        json.dumps(sorted(by_row.values(), key=lambda r: order.get(r["id"], 1e9)), indent=1) + "\n")
    (IMPL / "checks.json").write_text(json.dumps(
        {"about": "Distinct checks from the detection assessment (handoff-detection.md step 1). Source of truth for "
                  "tools/assessment.py render; entries per check are listed in assessment.json.",
         "checks": list(by_check.values())}, indent=1) + "\n")


def benign_stated(entry):
    return short(entry["benign_cases"]).lower() != "not stated"


def check():
    entries, _, assignment, _ = load()
    rows, checks = load_results()
    errors, seen = [], collections.Counter(r["id"] for r in rows)
    check_ids = collections.Counter(c["id"] for c in checks)
    errors += [f"check defined {n} times: {i}" for i, n in check_ids.items() if n > 1]
    errors += [f"assessed {n} times: {i}" for i, n in seen.items() if n > 1]
    used = collections.Counter()
    for r in rows:
        e = entries.get(r["id"])
        if e is None:
            errors.append(f"not a catalog entry: {r['id']}")
            continue
        if r["group"] != assignment[r["id"]]["group"]:
            errors.append(f"{r['id']}: group {r['group']} but assignment says {assignment[r['id']]['group']}")
        if r["assessability"] not in CLASSES:
            errors.append(f"{r['id']}: unknown class {r['assessability']}")
        if r["assessability"] == "definite" and e["conflict"]:
            errors.append(f"{r['id']}: conflict entry cannot be definite")
        if r["assessability"] == "definite" and benign_stated(e):
            errors.append(f"{r['id']}: benign cases stated, at most strong")
        if not short(r.get("reason")):
            errors.append(f"{r['id']}: no reason")
        for cid in [r.get("check_id")] + r.get("also", []):
            if cid is None:
                continue
            if cid not in check_ids:
                errors.append(f"{r['id']}: unknown check {cid}")
            used[cid] += 1
        if r["assessability"] == "not-safe" and r.get("check_id"):
            kind = next((c["kind"] for c in checks if c["id"] == r["check_id"]), None)
            if kind != "docs":
                errors.append(f"{r['id']}: not-safe entry mapped to a {kind} check")
    for c in checks:
        if c["kind"] not in KINDS:
            errors.append(f"{c['id']}: unknown kind {c['kind']}")
        if c["decision"] not in DECISIONS:
            errors.append(f"{c['id']}: unknown decision {c['decision']}")
        if c["size"] not in ("S", "M", "L"):
            errors.append(f"{c['id']}: unknown size {c['size']}")
        if not used[c["id"]]:
            errors.append(f"{c['id']}: not used by any entry")
    missing = [i for i in entries if i not in seen]
    for err in errors:
        print("ERROR", err)
    print(f"{len(rows)} assessed, {len(missing)} not yet assessed, {len(checks)} checks, {len(errors)} errors")
    return not errors


def families(entry_ids, entries, id_map, instances):
    fams = set()
    for i in entry_ids:
        for member in entries[i]["member_instances"]:
            inst = instances.get(id_map.get(member, {}).get("instance_id"))
            if inst:
                fams.add(inst["family"])
    return len(fams)


def severity(entry_ids, entries):
    codes = {c for i in entry_ids for c in entries[i]["consequences"] or []}
    for level in ("high", "medium", "low"):
        hits = sorted(c for c in codes if SEVERITY.get(c) == level)
        if hits:
            return f"{level} ({','.join(hits)})"
    return "-"


def render():
    entries, tree, assignment, coverage = load()
    rows, checks = load_results()
    by_id = {r["id"]: r for r in rows}
    id_map = json.loads((SYN / "compact" / "id-map.json").read_text())
    instances = {}
    for line in (SYN / "instances.jsonl").read_text().splitlines():
        inst = json.loads(line)
        instances[inst["instance_id"]] = inst
    entries_of = collections.defaultdict(list)
    for r in rows:
        for cid in [r.get("check_id")] + r.get("also", []):
            if cid:
                entries_of[cid].append(r["id"])

    out = ["# Detection assessment: what hpc-compose can check", "",
           "Generated by `tools/assessment.py render` from `implementation/assessment.json` (one row per entry) and "
           "`implementation/checks.json` (one row per distinct check); do not edit by hand. Method and class "
           "definitions: [handoff-detection.md](../handoff-detection.md), step 1.", "",
           f"{len(rows)} of {len(entries)} entries assessed; {len(checks)} distinct checks.", "",
           "## Assessability by hierarchy category", "",
           "Safe = prevented + definite + strong (decidable from the spec alone). Borderline-scope entries are "
           "counted but await the H3 decision.", ""]
    header = ["Node", "Entries", "Assessed", "prevented", "definite", "strong", "Safe", "profile", "raw-only",
              "runtime", "not-safe", "Borderline"]
    table = []
    totals = collections.Counter()
    for root, category in categories(tree):
        ids = ["AP-" + m for g in category["children"] for m in g["members"]]
        assessed = [by_id[i] for i in ids if i in by_id]
        counts = collections.Counter(r["assessability"] for r in assessed)
        safe = sum(counts[c] for c in SAFE)
        border = sum(1 for i in ids if entries[i]["scope"] == "borderline")
        cells = [len(ids), len(assessed)] + [counts[c] for c in CLASSES[:3]] + [safe] + \
                [counts[c] for c in CLASSES[3:]] + [border]
        totals.update(dict(zip(header[1:], cells)))
        table.append([f"{category['id']} {category['name']}"] + cells)
    table.append(["**Total**"] + [totals[h] for h in header[1:]])
    out += ["| " + " | ".join(header) + " |", "| --- |" + " ---: |" * (len(header) - 1)]
    out += ["| " + " | ".join(str(c) for c in row) + " |" for row in table]

    waves = [("1. Defects in hpc-compose (fix first, each with a regression test)", ("fix-defect",)),
             ("2. New validation errors and lint rules (after the rule registry, see rule-architecture.md)",
              ("validation-error", "lint-warning")),
             ("3. Preflight with a profile or the live cluster", ("preflight-profile", "preflight-live")),
             ("4. Anti-patterns hpc-compose generates itself, runtime advice and docs",
              ("render-change", "runtime-advice", "command-text", "docs"))]
    used_by = collections.defaultdict(list)
    for r in rows:
        for cid in [r.get("check_id")] + r.get("also", []):
            if cid:
                used_by[cid].append(r["id"][3:])
    out += ["", "## Shortlist: checks decided 'now', in implementation waves", ""]
    for title, kinds in waves:
        mine = sorted((c for c in checks if c["decision"] == "now" and c["kind"] in kinds),
                      key=lambda c: (c.get("defect") or 99, c["size"], c["id"]))
        if not mine:
            continue
        out += [f"**{title}** ({len(mine)})", ""]
        for c in mine:
            defect = f" (defect #{c['defect']})" if c.get("defect") else ""
            status = f" **{c['status']}**" if c.get("status") else ""
            gaps = [f"pending {', '.join(i[3:] for i in c['pending'])}"] if c.get("pending") else []
            gaps += [c["note"]] if c.get("note") else []
            if gaps:
                status += f" ({'; '.join(gaps)})"
            out.append(f"- `{c['id']}`{defect}{status}, {c['size']}: {c['title']}. Entries: "
                       f"{', '.join(sorted(set(used_by[c['id']])))}.")
        out.append("")

    out += ["## Agent-skill view by hierarchy category", "",
            "How a coding agent with the catalog would handle each entry in a raw Slurm script, by detectability tier: "
            "T1 read the script text, T2 read it with Slurm semantics, T3 consult site documentation or cluster facts "
            "(sinfo, scontrol), T4 measure (sacct, seff, hpc-compose stats), T5 ask the user. Tool-backed = the entry is "
            "prevented by hpc-compose or has a check (any decision), so the skill can delegate when the user works with "
            "an hpc-compose spec.", ""]
    header2 = ["Node", "Entries", "T1 read", "T2 read+semantics", "T3 site facts", "T4 measure", "T5 ask",
               "Tool-backed", "Check now"]
    decision = {c["id"]: c["decision"] for c in checks}
    totals2 = collections.Counter()
    out += ["| " + " | ".join(header2) + " |", "| --- |" + " ---: |" * (len(header2) - 1)]
    for root, category in categories(tree):
        ids = ["AP-" + m for g in category["children"] for m in g["members"]]
        tiers = collections.Counter(entries[i]["detectability_tier"] for i in ids)
        backed = sum(1 for i in ids if i in by_id and (by_id[i]["assessability"] == "prevented"
                                                      or by_id[i].get("check_id")))
        now = sum(1 for i in ids if i in by_id and any(decision.get(c) == "now" for c in
                                                       [by_id[i].get("check_id")] + by_id[i].get("also", [])))
        cells = [len(ids)] + [tiers[t] for t in ("T1", "T2", "T3", "T4", "T5")] + [backed, now]
        totals2.update(dict(zip(header2[1:], cells)))
        out.append("| " + " | ".join(str(c) for c in [f"{category['id']} {category['name']}"] + cells) + " |")
    out.append("| " + " | ".join(str(c) for c in ["**Total**"] + [totals2[h] for h in header2[1:]]) + " |")

    out += ["", "## Distinct checks by hierarchy category", "",
            "Severity is the worst consequence over the check's entries (high F1/F4/F8, medium F2/F3/F5, low "
            "F6/F7). Families are counted once across the entries. Kinds: fix-defect, render-change (turns the "
            "entries into P), validation-error, lint-warning, preflight-profile (needs a cluster profile), "
            "preflight-live (asks the live cluster, e.g. sbatch --test-only), command-text, runtime-advice, docs.",
            ""]
    check_category = {}
    for c in checks:
        cats = collections.Counter(assignment[i]["category"] for i in entries_of[c["id"]])
        check_category[c["id"]] = c.get("category") or (cats.most_common(1)[0][0] if cats else "-")
    for root, category in categories(tree):
        mine = [c for c in checks if check_category[c["id"]] == category["id"]]
        if not mine:
            continue
        out += [f"### {category['id']} {category['name']}", "",
                "| Check | Kind | Entries | Location | Fields (exist) | Size | Families / verified | Severity | "
                "Decision |", "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
        for c in sorted(mine, key=lambda c: (DECISIONS.index(c["decision"]), c["id"])):
            ids = sorted(entries_of[c["id"]])
            ver = [entries[i]["evidence"]["verified_share"] or 0 for i in ids]
            fields = ", ".join(f"`{f}`" for f in c.get("fields", [])) or "-"
            defect = f" #{c['defect']}" if c.get("defect") else ""
            out.append(
                f"| **{c['id']}**: {c['title']} | {c['kind']}{defect} | "
                f"{', '.join(i[3:] for i in ids)} | `{c['location']}` | {fields} ({c['fields_exist']}) | {c['size']} | "
                f"{families(ids, entries, id_map, instances)} / {max(ver) if ver else 0:.2f} | "
                f"{severity(ids, entries)} | **{c['decision']}**"
                f"{' (' + c['status'] + ')' if c.get('status') else ''}: {c['reason']} |")
        out.append("")
    (IMPL / "check-candidates.md").write_text("\n".join(out) + "\n")
    print(f"wrote {IMPL / 'check-candidates.md'}")


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "input" and len(sys.argv) == 3:
        input_for(sys.argv[2])
    elif sys.argv[1:] == ["add"]:
        add()
        check()
    elif sys.argv[1:] == ["check"]:
        sys.exit(0 if check() else 1)
    elif sys.argv[1:] == ["render"]:
        if check():
            render()
        else:
            sys.exit(1)
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
