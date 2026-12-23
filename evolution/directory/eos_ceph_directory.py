#!/usr/bin/env python3
"""Plot directory operation times of EOS and Ceph in one chart.

Reads {eos,ceph}_file_{creation,deletion,listing,stat}.csv from the directory
(default: the script's own directory). Each line of a file is

    <number of entries>,<time it took in nanoseconds>

and writes eos_ceph_directory.png there: time in seconds against the number
of entries, both axes logarithmic (base 10). Lines starting with "#" are
comments. Each operation has its own
color; EOS is drawn as solid lines with circles, Ceph as dashed lines with
squares. Needs matplotlib.

  python3 eos_ceph_directory.py [--dir DIR] [--output FILE]
"""

import argparse
import csv
import math
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator  # noqa: E402

# operation: color (validated palette, slots 1-4 in order; deletion in the red-orange slot)
OPERATIONS = {
    "creation": "#2a78d6",
    "deletion": "#eb6834",
    "listing": "#1baf7a",
    "stat": "#eda100",
}
SYSTEMS = {  # system: (label, line style, marker)
    "eos": ("EOS", "-", "o"),
    "ceph": ("Ceph", "--", "s"),
}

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
    """(entries, seconds) pairs, sorted by the number of entries."""
    points = []
    with open(path, newline="") as f:
        for row in csv.reader(f):
            if not row or not row[0].strip() or row[0].lstrip().startswith("#"):
                continue    # empty line or comment
            try:
                points.append((int(row[0]), int(row[1]) / 1e9))
            except (ValueError, IndexError):
                print("{}: ignoring line {}".format(path, ",".join(row)), file=sys.stderr)
    return sorted(points)


def power_of_ten(value, _pos=None):
    """Axis numbers: 1, 10, 100, 1K, 10K, 1M, 10M; 0.001 and so on below 1."""
    if value >= 1e6:
        return "{:g}M".format(value / 1e6)
    if value >= 1e3:
        return "{:g}K".format(value / 1e3)
    return "{:g}".format(value)


def seconds(value, _pos=None):
    if value >= 1:
        return "{:,.0f}".format(value)
    return "{:g}".format(value)


def spread(positions, min_gap):
    """Move label positions (log10 values) apart by at least min_gap, keeping their order."""
    order = sorted(range(len(positions)), key=lambda i: positions[i])
    placed = list(positions)
    for previous, current in zip(order, order[1:]):
        placed[current] = max(placed[current], placed[previous] + min_gap)
    # centre the adjusted group on the original positions
    shift = (sum(positions) - sum(placed)) / len(placed)
    return [p + shift for p in placed]


def plot(series, path):
    fig, ax = plt.subplots(figsize=(9, 5.6), dpi=150)
    fig.subplots_adjust(left=0.10, right=0.80, top=0.80, bottom=0.11)
    fig.text(0.10, 0.94, "Directory operations: time vs number of entries",
             fontsize=13, fontweight="semibold", color=INK)
    fig.text(0.10, 0.905, "EOS solid, Ceph dashed; one color per operation",
             fontsize=9.5, color=INK_2)

    ax.set_xscale("log", base=10)
    ax.set_yscale("log", base=10)
    for axis in (ax.xaxis, ax.yaxis):
        axis.set_major_locator(LogLocator(base=10, subs=(1.0,)))
        axis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(power_of_ten))
    ax.yaxis.set_major_formatter(FuncFormatter(seconds))
    ax.set_xlabel("number of entries (log scale)")
    ax.set_ylabel("time (s, log scale)")
    ax.grid(True, axis="y", color=GRID, linewidth=1, linestyle="-")
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.tick_params(axis="y", length=0)

    ends = []   # (x, y, text) at the end of each line
    for (system, operation), points in series.items():
        label, style, marker = SYSTEMS[system]
        color = OPERATIONS[operation]
        xs = [p[0] for p in points]
        ys = [p[1] for p in points]
        ax.plot(xs, ys, color=color, linestyle=style, linewidth=2, dash_capstyle="round",
                solid_joinstyle="round", marker=marker, markersize=7, markerfacecolor=color,
                markeredgecolor=SURFACE, markeredgewidth=1.5, zorder=3)
        ends.append((xs[-1], ys[-1], "{} ({})".format(operation, label)))

    # line-end labels in text ink, spread apart where lines end close together
    low, high = ax.get_ylim()
    decades = math.log10(high / low)
    min_gap = decades * 0.045
    positions = spread([math.log10(y) for _, y, _ in ends], min_gap)
    right = max(x for x, _, _ in ends)
    for (x, y, text), position in zip(ends, positions):
        ax.annotate(text, xy=(x, y), xytext=(right * 1.8, 10 ** position),
                    textcoords="data", va="center", ha="left", fontsize=8.5, color=INK,
                    annotation_clip=False,
                    arrowprops=dict(arrowstyle="-", color=MUTED, linewidth=0.6,
                                    shrinkA=0, shrinkB=4))
    ax.set_ylim(low, high)

    color_handles = [Line2D([], [], color=c, linewidth=2, label=o) for o, c in OPERATIONS.items()]
    style_handles = [Line2D([], [], color=INK_2, linestyle=s, marker=m, markersize=6,
                            linewidth=2, label=l) for l, s, m in SYSTEMS.values()]
    fig.legend(handles=color_handles + style_handles, loc="upper left",
               bbox_to_anchor=(0.095, 0.88), ncol=6, handlelength=2.4, columnspacing=1.4,
               borderaxespad=0)

    fig.savefig(path, facecolor=SURFACE)
    plt.close(fig)
    print("wrote", path)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", default=os.path.dirname(os.path.abspath(__file__)),
                        help="directory with the CSV files (default: the script's directory)")
    parser.add_argument("--output", default="eos_ceph_directory.png",
                        help="chart file name, relative to --dir (default: %(default)s)")
    args = parser.parse_args()

    series = {}
    for operation in OPERATIONS:
        for system in SYSTEMS:
            path = os.path.join(args.dir, "{}_file_{}.csv".format(system, operation))
            if not os.path.exists(path):
                print("skipping {}: not found".format(path), file=sys.stderr)
                continue
            points = load(path)
            if points:
                series[(system, operation)] = points
    if not series:
        sys.exit("no data found in {}".format(args.dir))
    plot(series, os.path.join(args.dir, args.output))


if __name__ == "__main__":
    main()
