"""Draw the README figure from the committed results: python scripts/make_figures.py (needs matplotlib)."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
BLUE, ORANGE, INK, MUTED = "#257de0", "#f47230", "#191919", "#666666"


def main():
    result = json.loads((ROOT / "results" / "metrics.json").read_text())
    total, valid = result["bronze_lines"], result["valid_lines"]
    excluded = sorted(result["excluded_lines"].items(), key=lambda item: -item[1])
    if valid + sum(n for _, n in excluded) != total:
        raise SystemExit("valid plus excluded lines do not add up to the input")
    rows = [("valid sales line", valid)] + [(f"excluded: {k.replace('_', ' ')}", n)
                                             for k, n in excluded]
    plt.rcParams.update({"font.size": 11, "text.color": INK, "xtick.color": MUTED,
                         "ytick.color": INK})
    fig, ax = plt.subplots(figsize=(8.5, 4))
    y = range(len(rows))
    ax.barh(y, [n for _, n in rows], color=[BLUE] + [ORANGE] * len(excluded))
    for i, (_, n) in enumerate(rows):
        ax.text(n + total * 0.01, i, f"{n:,} ({n / total:.1%})", va="center", fontsize=10)
    ax.set_yticks(y, [name for name, _ in rows])
    ax.invert_yaxis()
    ax.set_xlim(0, valid * 1.25)
    ax.set_xticks([])
    ax.set_title(f"All {total:,} input lines are accounted for", loc="left", fontsize=12,
                 fontweight="bold")
    ax.spines[["top", "right", "bottom"]].set_visible(False)
    ax.tick_params(length=0)
    fig.tight_layout()
    out = ROOT / "docs" / "line_accounting.png"
    out.parent.mkdir(exist_ok=True)
    fig.savefig(out, dpi=160, facecolor="white")


if __name__ == "__main__":
    main()
