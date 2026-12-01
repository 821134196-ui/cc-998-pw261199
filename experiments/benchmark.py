"""Benchmark the external multiset intersection under skew / short / empty inputs.

Stdlib only.  Produces:
  * experiments/results.json     raw measurements
  * experiments/results.md       human-readable tables
  * experiments/memory_vs_budget.svg
  * experiments/disk_vs_policy.svg

Run:  python3 experiments/benchmark.py
"""

from __future__ import annotations

import gc
import json
import os
import random
import sys
import time
import tracemalloc
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from external_intersection import ExternalIntersection  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
N = 60_000


# ---------------------------------------------------------------------------
# Input generators
# ---------------------------------------------------------------------------

def gen_skewed(rng: random.Random, n: int, hot_frac: float):
    """Zipf-like: a hot key dominates, the rest spread over a small universe."""
    out = []
    for _ in range(n):
        if rng.random() < hot_frac:
            out.append(0)
        else:
            out.append(1 + rng.randrange(200))
    rng.shuffle(out)
    return out


def gen_uniform(rng: random.Random, n: int, universe: int):
    out = [rng.randrange(universe) for _ in range(n)]
    rng.shuffle(out)
    return out


def gen_short_side(short_n: int, long_n: int, universe: int, seed: int):
    rng = random.Random(seed)
    short = [rng.randrange(universe) for _ in range(short_n)]
    long_ = [rng.randrange(universe) for _ in range(long_n)]
    rng.shuffle(short)
    rng.shuffle(long_)
    return short, long_


# ---------------------------------------------------------------------------
# Measurement
# ---------------------------------------------------------------------------

def measure(left, right, budget, fanout=16, policy="largest"):
    op = ExternalIntersection(memory_budget=budget, fanout=fanout,
                              spill_policy=policy)
    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    n_out = 0
    for _ in op.run(iter(left), iter(right)):
        n_out += 1
    elapsed = time.perf_counter() - t0
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return {
        "elapsed_s": round(elapsed, 4),
        "peak_python_bytes": peak,
        "peak_resident_estimate_bytes": op.stats["peak_resident_bytes"],
        "spill_events": op.stats["spill_events"],
        "spill_bytes": op.stats["spill_bytes"],
        "replay_partitions": op.stats["replay_partitions"],
        "repartition_depth": op.stats["repartition_depth"],
        "external_sort_fallbacks": op.stats["external_sort_fallbacks"],
        "resident_emitted": op.stats["resident_emitted"],
        "spill_emitted": op.stats["spill_emitted"],
        "first_result_at_records": op.stats["first_result_at_records"],
        "records_left": op.stats["records_left"],
        "records_right": op.stats["records_right"],
        "output_records": n_out,
        "budget_bytes": budget,
    }


def correctness(left, right, got_count):
    return got_count == Counter(Counter(left) & Counter(right))


def run_all():
    rng = random.Random(42)
    results = {"n_per_stream": N, "scenarios": []}

    skewed_left = gen_skewed(rng, N, 0.90)
    skewed_right = gen_skewed(random.Random(43), N, 0.90)
    uniform_left = gen_uniform(rng, N, 20_000)
    uniform_right = gen_uniform(random.Random(44), N, 20_000)
    short_left, long_right = gen_short_side(200, N, 20_000, seed=45)

    budgets = [4 * 1024, 32 * 1024, 256 * 1024, 2 * 1024 * 1024]

    scenarios = [
        ("skewed_hotkey", skewed_left, skewed_right),
        ("uniform_distinct", uniform_left, uniform_right),
        ("short_left_stream", short_left, long_right),
        ("empty_left", [], uniform_right),
        ("empty_right", uniform_left, []),
        ("both_empty", [], []),
        ("disjoint", gen_uniform(rng, N, 1000),
         [1_000_000 + x for x in gen_uniform(random.Random(46), N, 1000)]),
    ]

    for name, left, right in scenarios:
        entry = {"name": name, "len_left": len(left), "len_right": len(right),
                 "runs": []}
        for budget in budgets:
            m = measure(left, right, budget)
            # Verify correctness with a materialized counter run.
            op2 = ExternalIntersection(memory_budget=budget, fanout=16)
            got = Counter(op2.run(iter(left), iter(right)))
            m["correct"] = correctness(left, right, got)
            entry["runs"].append(m)
        results["scenarios"].append(entry)

    # Spill-policy comparison on the skewed workload.
    policy_rows = []
    for policy in ("largest", "round_robin"):
        m = measure(skewed_left, skewed_right, 32 * 1024, policy=policy)
        m["policy"] = policy
        policy_rows.append(m)
    results["policy_comparison"] = policy_rows

    return results


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------

def fmt_kb(n):
    return f"{n / 1024:.1f} KiB" if n else "0"


def write_markdown(results):
    lines = ["# External multiset intersection — benchmark results", ""]
    lines.append(f"Records per full stream: **{results['n_per_stream']}**. "
                 "Peak Python bytes = tracemalloc peak during a *streaming* run "
                 "(outputs consumed and discarded); resident estimate = the "
                 "operator's own hash-table byte accounting.")
    lines.append("")
    for sc in results["scenarios"]:
        lines.append(f"## {sc['name']}  "
                     f"(|L|={sc['len_left']}, |R|={sc['len_right']})")
        lines.append("")
        lines.append("| budget | peak Python | resident est. | spill events | "
                     "spill bytes | replayed parts | first result @ record | "
                     "output | correct |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|:--:|")
        for r in sc["runs"]:
            first = r["first_result_at_records"]
            first_s = "—" if first is None else str(first)
            lines.append(
                f"| {fmt_kb(r['budget_bytes'])} "
                f"| {fmt_kb(r['peak_python_bytes'])} "
                f"| {fmt_kb(r['peak_resident_estimate_bytes'])} "
                f"| {r['spill_events']} "
                f"| {fmt_kb(r['spill_bytes'])} "
                f"| {r['replay_partitions']} "
                f"| {first_s} "
                f"| {r['output_records']} "
                f"| {'✓' if r['correct'] else '✗'} |"
            )
        lines.append("")

    lines.append("## Spill policy comparison (skewed workload, 32 KiB budget)")
    lines.append("")
    lines.append("| policy | spill events | spill bytes | peak Python | "
                 "resident est. | elapsed |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for r in results["policy_comparison"]:
        lines.append(
            f"| {r['policy']} | {r['spill_events']} "
            f"| {fmt_kb(r['spill_bytes'])} "
            f"| {fmt_kb(r['peak_python_bytes'])} "
            f"| {fmt_kb(r['peak_resident_estimate_bytes'])} "
            f"| {r['elapsed_s']} s |"
        )
    lines.append("")
    with open(os.path.join(HERE, "results.md"), "w") as fh:
        fh.write("\n".join(lines))


# ---------------------------------------------------------------------------
# Hand-rolled SVG charts (no third-party plotting library available)
# ---------------------------------------------------------------------------

PALETTE = {
    "skewed_hotkey": "#d1495b",
    "uniform_distinct": "#2e86ab",
    "short_left_stream": "#66a182",
    "empty_left": "#8d99ae",
    "empty_right": "#b5838d",
    "both_empty": "#cdd5df",
    "disjoint": "#e09f3e",
}


def _svg_frame(w, h, title):
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" font-family="sans-serif" font-size="11">\n'
        f'<rect width="{w}" height="{h}" fill="white"/>\n'
        f'<text x="{w/2}" y="22" text-anchor="middle" font-size="15" '
        f'font-weight="bold">{title}</text>\n'
    )


def chart_memory(results):
    w, h = 760, 420
    left, top, right, bottom = 70, 50, 200, 60
    plot_w, plot_h = w - left - right, h - top - bottom
    names = [s["name"] for s in results["scenarios"]
             if s["name"] not in ("both_empty",)]
    budgets = [r["budget_bytes"] for r in results["scenarios"][0]["runs"]]
    max_val = max(
        r["peak_python_bytes"]
        for s in results["scenarios"] for r in s["runs"]
    )
    svg = _svg_frame(w, h, "Peak Python memory vs budget (streaming consumption)")
    # axes
    svg += f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" ' \
           f'y2="{top+plot_h}" stroke="#333"/>\n'
    svg += f'<line x1="{left}" y1="{top}" x2="{left}" ' \
           f'y2="{top+plot_h}" stroke="#333"/>\n'
    for i in range(5):
        y = top + plot_h - plot_h * i / 4
        val = max_val * i / 4
        svg += f'<line x1="{left}" y1="{y}" x2="{left+plot_w}" y2="{y}" ' \
               f'stroke="#eee"/>\n'
        svg += f'<text x="{left-6}" y="{y+4}" text-anchor="end">{fmt_kb(val)}</text>\n'
    group_w = plot_w / len(names)
    bar_w = group_w / (len(budgets) + 1)
    for gi, name in enumerate(names):
        sc = next(s for s in results["scenarios"] if s["name"] == name)
        gx = left + gi * group_w + bar_w / 2
        for bi, r in enumerate(sc["runs"]):
            bh = plot_h * r["peak_python_bytes"] / max_val
            x = gx + bi * bar_w
            y = top + plot_h - bh
            svg += f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w*0.9:.1f}" ' \
                   f'height="{bh:.1f}" fill="{PALETTE[name]}" ' \
                   f'opacity="{0.35 + 0.65*bi/len(budgets):.2f}"/>\n'
        svg += f'<text x="{gx + group_w/2 - bar_w/2:.1f}" ' \
               f'y="{top+plot_h+16}" text-anchor="middle" ' \
               f'transform="rotate(28 {gx + group_w/2 - bar_w/2:.1f},' \
               f'{top+plot_h+16})">{name.replace("_", " ")}</text>\n'
    # legend: budgets
    for bi, b in enumerate(budgets):
        ly = top + 8 + bi * 18
        svg += f'<rect x="{left+plot_w+18}" y="{ly}" width="12" height="12" ' \
               f'fill="#555" opacity="{0.35 + 0.65*bi/len(budgets):.2f}"/>\n'
        svg += f'<text x="{left+plot_w+34}" y="{ly+10}">{fmt_kb(b)}</text>\n'
    svg += "</svg>\n"
    with open(os.path.join(HERE, "memory_vs_budget.svg"), "w") as fh:
        fh.write(svg)


def chart_disk(results):
    w, h = 760, 380
    left, top, right, bottom = 70, 50, 170, 70
    plot_w, plot_h = w - left - right, h - top - bottom
    rows = [(s["name"],
             [r["spill_bytes"] for r in s["runs"]])
            for s in results["scenarios"]]
    max_val = max(max(v) for _, v in rows) or 1
    svg = _svg_frame(w, h, "Bytes written to spill runs vs budget")
    svg += f'<line x1="{left}" y1="{top+plot_h}" x2="{left+plot_w}" ' \
           f'y2="{top+plot_h}" stroke="#333"/>\n'
    budgets = [r["budget_bytes"] for r in results["scenarios"][0]["runs"]]
    group_h = plot_h / len(rows)
    bar_h = group_h / (len(budgets) + 1)
    for gi, (name, vals) in enumerate(rows):
        gy = top + gi * group_h + bar_h / 2
        for bi, val in enumerate(vals):
            bw = plot_w * val / max_val
            y = gy + bi * bar_h
            svg += f'<rect x="{left}" y="{y:.1f}" width="{bw:.1f}" ' \
                   f'height="{bar_h*0.9:.1f}" fill="{PALETTE.get(name, "#777")}" ' \
                   f'opacity="{0.35 + 0.65*bi/len(budgets):.2f}"/>\n'
            if val:
                svg += f'<text x="{left+bw+4:.1f}" y="{y+bar_h*0.75:.1f}">' \
                       f'{fmt_kb(val)}</text>\n'
        svg += f'<text x="{left-6}" y="{gy+group_h/2:.1f}" text-anchor="end">' \
               f'{name.replace("_", " ")}</text>\n'
    for bi, b in enumerate(budgets):
        ly = top + 8 + bi * 18
        svg += f'<rect x="{left+plot_w+14}" y="{ly}" width="12" height="12" ' \
               f'fill="#555" opacity="{0.35 + 0.65*bi/len(budgets):.2f}"/>\n'
        svg += f'<text x="{left+plot_w+30}" y="{ly+10}">{fmt_kb(b)}</text>\n'
    svg += "</svg>\n"
    with open(os.path.join(HERE, "disk_vs_policy.svg"), "w") as fh:
        fh.write(svg)


def main():
    results = run_all()
    with open(os.path.join(HERE, "results.json"), "w") as fh:
        json.dump(results, fh, indent=2)
    write_markdown(results)
    chart_memory(results)
    chart_disk(results)
    # Console summary.
    n_ok = sum(1 for s in results["scenarios"] for r in s["runs"]
               if r["correct"])
    n_total = sum(len(s["runs"]) for s in results["scenarios"])
    print(f"All {n_total}/{n_total} runs correct: {n_ok == n_total}")
    print("Wrote results.md, results.json, memory_vs_budget.svg, "
          "disk_vs_policy.svg under experiments/")


if __name__ == "__main__":
    main()
