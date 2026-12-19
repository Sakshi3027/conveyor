# grouped bars: throughput before and after the single-queue claim fix
import csv, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

def load(p):
    return {(r["workers"], r["concurrency"]): int(r["jobs_per_sec"]) for r in csv.DictReader(open(p))}

before, after = load("load/results/bench-before.csv"), load("load/results/bench.csv")
keys = list(after)
labels = [f"{w} worker{'s' if w != '1' else ''}\n{c} slots" for w, c in keys]
x = range(len(keys))
w = 0.38

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10})
fig, ax = plt.subplots(figsize=(9, 4.2), dpi=150)
b1 = ax.bar([i - w / 2 - 0.01 for i in x], [before[k] for k in keys], w, color="#b4b4b4", label="queue = any(...)")
b2 = ax.bar([i + w / 2 + 0.01 for i in x], [after[k] for k in keys], w, color="#257de0", label="queue = $1")
for bars in (b1, b2):
    for r in bars:
        ax.annotate(f"{r.get_height():,}", (r.get_x() + r.get_width() / 2, r.get_height()),
                    xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8, color="#191919")
ax.set_xticks(list(x), labels, color="#666666")
ax.set_ylabel("no-op jobs per second", color="#666666")
ax.set_title("draining 50k jobs, before and after the claim query fix", loc="left", color="#191919")
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
ax.spines["left"].set_color("#cccccc"); ax.spines["bottom"].set_color("#cccccc")
ax.yaxis.grid(True, color="#eeeeee"); ax.set_axisbelow(True)
ax.tick_params(colors="#666666")
ax.legend(frameon=False, loc="upper left")
fig.tight_layout()
fig.savefig(sys.argv[1] if len(sys.argv) > 1 else "docs/images/throughput.png")
