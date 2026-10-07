#!/usr/bin/env python3
"""G1 saturation (protocol amendment, batch 3): new catalog entries per added center.

  saturation.py   prints the curve and writes synthesis/saturation.json

Order: the 14 run-1 producers (alphabetical), then the 32 sampled operators in sample order (seed 20261006).
Two curves are reported:
  g1_only   distinct entries supported by G1 members of the centers so far
  marginal  of those, entries that no non-G1 stream supports (what the centers add beyond the other streams)
A mean curve over 1,000 random center orders is added, to show that the result does not hinge on one order.
"""
import collections
import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SYN = ROOT / "synthesis"
G1 = ROOT / "grey" / "g1"


def main():
    exclusions = SYN / "exclusions.json"
    excluded = set(json.loads(exclusions.read_text())["sources"]) if exclusions.exists() else set()
    producer_of = {}
    for path in G1.glob("*.in.jsonl"):
        for line in path.read_text().splitlines():
            row = json.loads(line)
            if "gid" in row and row["gid"] not in excluded:  # frame.in.jsonl lists sites, not pages
                producer_of[row["gid"]] = row["producer"]
    id_map = json.loads((SYN / "compact" / "id-map.json").read_text())
    entries = json.loads((SYN / "antipatterns.json").read_text())
    by_center = collections.defaultdict(set)
    non_g1 = set()
    for e in entries:
        for cid in e["member_instances"]:
            source = id_map[cid]["source_id"]
            if source in producer_of:
                by_center[producer_of[source]].add(e["id"])
            else:
                non_g1.add(e["id"])
    producers = set(producer_of.values())
    # Page producers may carry a system suffix ("... (Toubkal, ASCC)"); match sampled operators by prefix.
    sampled = [next((p for p in sorted(producers) if p == s["operator"] or p.startswith(s["operator"] + " (")), None)
               for s in json.loads((G1 / "sample.json").read_text())["sample"]]
    sampled = [p for p in sampled if p]  # non-Slurm operators have no pages
    run1 = sorted(producers - set(sampled))
    order = run1 + sampled

    def curve(centers):
        seen, rows = set(), []
        for c in centers:
            new = by_center.get(c, set()) - seen
            seen |= new
            rows.append({"center": c, "new": len(new), "new_marginal": len(new - non_g1),
                         "cumulative": len(seen), "cumulative_marginal": len(seen - non_g1)})
        return rows

    main_curve = curve(order)
    rng = random.Random(20261006)
    runs = [curve(rng.sample(order, len(order))) for _ in range(1000)]
    mean = [round(sum(r[i]["cumulative"] for r in runs) / len(runs), 1) for i in range(len(order))]
    last10 = main_curve[-10:]
    result = {"centers": len(order), "run1_centers": len(run1), "sampled_centers": len(order) - len(run1),
              "entries_total": len(entries), "entries_with_g1": main_curve[-1]["cumulative"],
              "entries_only_g1": main_curve[-1]["cumulative_marginal"],
              "last10_new": sum(r["new"] for r in last10),
              "last10_new_marginal": sum(r["new_marginal"] for r in last10),
              "curve": main_curve, "mean_cumulative_random_orders": mean}
    (SYN / "saturation.json").write_text(json.dumps(result, indent=1, ensure_ascii=False))
    print(json.dumps({k: v for k, v in result.items() if k not in ("curve", "mean_cumulative_random_orders")}))
    for r in main_curve:
        print(f"{r['cumulative']:4d} {r['cumulative_marginal']:3d}  +{r['new']:<3d} {r['center']}")


if __name__ == "__main__":
    main()
