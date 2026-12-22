#!/usr/bin/env python3
"""Compare fio results of EOS and Ceph: three charts per access pattern.

Reads {eos,ceph}_fio_{pattern}.json from the directory (default: the
script's own directory) and writes fio_{pattern}_{iops,bw,latency}.png
there, for the patterns randread, randwrite, read and write.

Each JSON file is a list of {"threads": N, "iops": ..., "bandwidth_mib": ...}.
The block size is derived from MiB/s / IOPS. The files hold no latency, so
the mean latency is derived with Little's law, threads / IOPS, which assumes
one I/O in flight per thread (fio iodepth=1). A point with a measured
"lat_mean_ms" uses that value instead. Both axes are logarithmic, so linear
scaling is a straight line and saturation a bend. Needs matplotlib.

  python3 eos_ceph_comparison.py [--dir DIR]
"""

import argparse
import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FixedLocator, FuncFormatter, LogLocator, NullLocator  # noqa: E402

PATTERNS = {
    "randread": "random reads",
    "randwrite": "random writes",
    "read": "sequential reads",
    "write": "sequential writes",
}
MEASURES = {  # file suffix: (title, axis label)
    "iops": ("IOPS", "IOPS"),
    "bw": ("MiB/s", "MiB/s"),
    "latency": ("mean latency", "mean latency (ms)"),
}
SYSTEMS = [("eos", "EOS", "#2a78d6"), ("ceph", "Ceph", "#eb6834")]  # validated palette slots 1-2

SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK_2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
BASELINE = "#c3c2b7"

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.size": 10,
    "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE,
    "axes.edgecolor": BASELINE,
    "axes.labelcolor": INK_2,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "xtick.labelcolor": INK_2,
    "ytick.labelcolor": INK_2,
    "text.color": INK,
    "legend.frameon": False,
    "legend.labelcolor": INK_2,
})


def load(path):
    with open(path) as f:
        points = sorted(json.load(f), key=lambda p: p["threads"])
    if not points:
        sys.exit("{}: no results".format(path))
    return points


def block_size_kib(points):
    """Block size from MiB/s / IOPS, rounded to whole KiB."""
    sizes = {round(p["bandwidth_mib"] * 1024 / p["iops"]) for p in points if p["iops"] > 0}
    return sizes.pop() if len(sizes) == 1 else None


def describe_size(kib):
    return "{} MiB".format(kib // 1024) if kib >= 1024 and kib % 1024 == 0 else "{} KiB".format(kib)


def compact(value, _pos=None):
    """Axis and label numbers: in full under 10,000, compact above (10K, 1.5M)."""
    if abs(value) >= 1e6:
        return "{:g}M".format(round(value / 1e6, 1))
    if abs(value) >= 1e4:
        return "{:g}K".format(round(value / 1e3, 1))
    if value >= 10 or value == int(value):
        return "{:,.0f}".format(value)
    return "{:.2g}".format(value)


def value(point, measure):
    if measure == "iops":
        return point["iops"]
    if measure == "bw":
        return point["bandwidth_mib"]
    if "lat_mean_ms" in point:
        return point["lat_mean_ms"]
    return point["threads"] / point["iops"] * 1000    # Little's law, iodepth=1


def plot(pattern, measure, series, block, path):
    description = PATTERNS[pattern]
    unit, ylabel = MEASURES[measure]
    derived = measure == "latency" and any("lat_mean_ms" not in p
                                           for _, points, _ in series for p in points)
    jobs = sorted({p["threads"] for _, points, _ in series for p in points})

    fig, ax = plt.subplots(figsize=(8, 4.8), dpi=150)
    fig.subplots_adjust(left=0.11, right=0.86, top=0.78, bottom=0.13)
    title = "{} {}: {} vs threads".format(block, description, unit) if block \
        else "{}: {} vs threads".format(description.capitalize(), unit)
    fig.text(0.11, 0.94, title, fontsize=13, fontweight="semibold", color=INK)
    fig.text(0.11, 0.895, "fio, EOS and Ceph" + (
        "; latency derived from IOPS, assuming one I/O in flight per thread" if derived else ""),
        fontsize=9.5, color=INK_2)

    ax.set_xscale("log", base=2)
    ax.xaxis.set_major_locator(FixedLocator(jobs))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _p: "{:g}".format(v)))
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(compact))
    ax.set_xlabel("threads (fio numjobs)")
    ax.set_ylabel(ylabel + ", log scale")
    ax.grid(True, axis="y", color=GRID, linewidth=1, linestyle="-")
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.tick_params(axis="y", length=0)

    for label, points, color in series:
        xs = [p["threads"] for p in points]
        ys = [value(p, measure) for p in points]
        ax.plot(xs, ys, color=color, linewidth=2, solid_joinstyle="round",
                solid_capstyle="round", marker="o", markersize=8, markerfacecolor=color,
                markeredgecolor=SURFACE, markeredgewidth=2, label=label, zorder=3)
        # value at the end of the line, in text ink (identity comes from the legend)
        end = compact(ys[-1]) + (" ms" if measure == "latency" else "")
        ax.annotate(end, (xs[-1], ys[-1]), xytext=(8, 0),
                    textcoords="offset points", va="center", ha="left", fontsize=9,
                    color=INK, clip_on=False)

    low, high = ax.get_ylim()
    if high / low > 1e3:   # many decades: 1/2/5 ticks would crowd
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0,)))

    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(0.105, 0.87),
               ncol=len(labels), handlelength=1.6, columnspacing=1.6, borderaxespad=0)
    fig.savefig(path, facecolor=SURFACE)
    plt.close(fig)
    print("wrote", path)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", default=os.path.dirname(os.path.abspath(__file__)),
                        help="directory with the JSON files and for the charts "
                             "(default: the script's directory)")
    args = parser.parse_args()

    for pattern in PATTERNS:
        series = []
        blocks = set()
        for name, label, color in SYSTEMS:
            path = os.path.join(args.dir, "{}_fio_{}.json".format(name, pattern))
            if not os.path.exists(path):
                print("skipping {}: {} not found".format(pattern, path), file=sys.stderr)
                break
            points = load(path)
            blocks.add(block_size_kib(points))
            series.append((label, points, color))
        else:
            if len(blocks) == 1 and None not in blocks:
                block = describe_size(blocks.pop())
            else:
                print("{}: EOS and Ceph block sizes differ or vary ({}); not shown in the title"
                      .format(pattern, blocks), file=sys.stderr)
                block = None
            for measure in MEASURES:
                plot(pattern, measure, series, block,
                     os.path.join(args.dir, "fio_{}_{}.png".format(pattern, measure)))


if __name__ == "__main__":
    main()
