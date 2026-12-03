#!/usr/bin/env python3
"""Plot the results of scan_ceph.py: IOPS, latency and bandwidth vs concurrent jobs.

  python3 plot_scan.py scan_20261201_101500/
      -> iops.png, latency.png, bandwidth.png in that directory
  python3 plot_scan.py scan_4k/ scan_1M_ba4M/ scan_4M_ba4M/ --compare-dir compare/
      -> the same per scan, plus compare_iops.png, compare_bandwidth.png and
         compare_latency_p99.png comparing up to three scans

Every point is the median of the repeats; IOPS and bandwidth also show the
min-max range of the repeats as a band, on a logarithmic y-axis (--linear-y to
change), so proportional scaling is a straight line and saturation a bend.
Needs matplotlib.
"""

import argparse
import json
import math
import os
import statistics
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import (FixedLocator, FuncFormatter, LogLocator,  # noqa: E402
                               NullLocator)

# reference palette, light mode: first three categorical slots (validated all-pairs)
SERIES = ["#2a78d6", "#eb6834", "#1baf7a"]   # blue, orange, aqua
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


def load(directory):
    """Per job count: medians and ranges over the repeats."""
    with open(os.path.join(directory, "summary.json")) as f:
        runs = json.load(f)
    if not runs:
        sys.exit("{}: no runs in summary.json".format(directory))
    pattern = {"randread": "random reads", "read": "sequential reads",
               "write": "sequential writes", "randwrite": "random writes",
               "randrw": "mixed random reads/writes"}
    label = "{} {}".format(runs[0].get("bs", "4k"), pattern[runs[0].get("rw", "randread")])
    print ( runs[0].get("ba"),  runs[0].get("bs"))
    #if runs[0].get("ba") and runs[0]["ba"] == runs[0].get("bs") and runs[0].get("bs") == "4M":
    if runs[0].get("ba") == "4M":
        label += ", {}-aligned".format(runs[0]["ba"])
    points = []
    for jobs in sorted({r["jobs"] for r in runs}):
        rs = [r for r in runs if r["jobs"] == jobs]
        point = {"jobs": jobs, "repeats": len(rs)}
        keys = ["iops", "bandwidth_mib", "lat_mean_ms", "lat_p50_ms", "lat_p99_ms"]
        if "read_lat_p99_ms" in rs[0]:
            keys += ["read_lat_p99_ms", "write_lat_p99_ms"]
        for key in keys:
            values = [r[key] for r in rs]
            point[key] = statistics.median(values)
            point[key + "_min"], point[key + "_max"] = min(values), max(values)
        points.append(point)
    return {"label": label, "points": points, "dir": directory}


def compact(value, _pos=None):
    """Axis numbers: in full under 10,000, compact above (10K, 1.5M)."""
    if abs(value) >= 1e6:
        return "{:g}M".format(round(value / 1e6, 1))
    if abs(value) >= 1e4:
        return "{:g}K".format(round(value / 1e3, 1))
    return "{:,.0f}".format(value) if value == int(value) else "{:g}".format(value)


def new_chart(title, subtitle, ylabel, jobs, log_y=False):
    fig, ax = plt.subplots(figsize=(8, 4.8), dpi=150)
    fig.subplots_adjust(left=0.11, right=0.86, top=0.82, bottom=0.13)
    fig.text(0.11, 0.94, title, fontsize=13, fontweight="semibold", color=INK)
    fig.text(0.11, 0.895, subtitle, fontsize=9.5, color=INK_2)
    ax.set_xscale("log", base=2)
    ax.xaxis.set_major_locator(FixedLocator(jobs))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _p: "{:g}".format(v)))
    if log_y:
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
        ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(compact))
    ax.set_xlabel("concurrent jobs (fio numjobs)")
    ax.set_ylabel(ylabel)
    ax.grid(True, axis="y", color=GRID, linewidth=1, linestyle="-")
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.tick_params(axis="y", length=0)
    return fig, ax


def draw_series(ax, xs, ys, color, band=None, label=None):
    if band:
        ax.fill_between(xs, band[0], band[1], color=color, alpha=0.10, linewidth=0)
    ax.plot(xs, ys, color=color, linewidth=2, solid_joinstyle="round", solid_capstyle="round",
            marker="o", markersize=8, markerfacecolor=color, markeredgecolor=SURFACE,
            markeredgewidth=2, label=label, zorder=3)


def end_label(ax, x, y, text):
    """Value at the end of a line, in text ink (never the series color)."""
    ax.annotate(text, (x, y), xytext=(8, 0), textcoords="offset points",
                va="center", ha="left", fontsize=9, color=INK, clip_on=False)


def legend_above(fig, ax):
    """Legend in one row under the subtitle, clear of the data."""
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(0.105, 0.885), ncol=len(labels),
               handlelength=1.6, columnspacing=1.6, borderaxespad=0)


def finish(fig, ax, path):
    if ax.get_yscale() == "linear":
        ax.set_ylim(bottom=0)
    else:
        low, high = ax.get_ylim()
        if math.log10(high / low) > 3:     # many decades: 1/2/5 ticks would crowd
            ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0,)))
    fig.savefig(path, facecolor=SURFACE)
    plt.close(fig)
    print("wrote", path)


def plot_scan(scan, log_y):
    pts = scan["points"]
    xs = [p["jobs"] for p in pts]
    repeats = max(p["repeats"] for p in pts)
    note = "median of {} runs".format(repeats) if repeats > 1 \
        else "one run per point"

    for key, unit, name in (("iops", "IOPS", "iops"),
                            ("bandwidth_mib", "MiB/s", "bandwidth")):
        fig, ax = new_chart("{}: {} vs concurrent jobs".format(scan["label"], unit), note,
                            unit + (" (log scale)" if log_y else ""), xs, log_y)
        ys = [p[key] for p in pts]
        band = ([p[key + "_min"] for p in pts], [p[key + "_max"] for p in pts]) \
            if repeats > 1 else None
        draw_series(ax, xs, ys, SERIES[0], band)
        end_label(ax, xs[-1], ys[-1], compact(ys[-1]) if ys[-1] >= 1e4
                  else "{:,.0f}".format(ys[-1]) if ys[-1] >= 10 else "{:.1f}".format(ys[-1]))
        finish(fig, ax, os.path.join(scan["dir"], name + ".png"))

    fig, ax = new_chart("{}: latency vs concurrent jobs".format(scan["label"]),
                        "median of {} run(s) per point".format(repeats), "latency (ms)", xs)
    fig.subplots_adjust(top=0.78)
    mixed = "read_lat_p99_ms" in pts[0]
    series = (("lat_mean_ms", "read_lat_p99_ms", "write_lat_p99_ms"),
              ("mean (all I/O)", "read p99", "write p99")) if mixed else \
        (("lat_mean_ms", "lat_p50_ms", "lat_p99_ms"), ("mean", "p50 (median)", "p99"))
    for color, key, label in zip(SERIES, *series):
        draw_series(ax, xs, [p[key] for p in pts], color, label=label)
    last_key = "write_lat_p99_ms" if mixed else "lat_p99_ms"
    p99 = pts[-1][last_key]
    digits = 0 if p99 >= 10 else 1 if p99 >= 1 else 2
    end_label(ax, xs[-1], p99, "{}p99 {:.{}f} ms".format("write " if mixed else "", p99, digits))
    legend_above(fig, ax)
    finish(fig, ax, os.path.join(scan["dir"], "latency.png"))


def plot_compare(scans, outdir, log_y):
    os.makedirs(outdir, exist_ok=True)
    xs = sorted({p["jobs"] for s in scans for p in s["points"]})
    for key, unit, name in (("iops", "IOPS", "compare_iops"),
                            ("bandwidth_mib", "MiB/s", "compare_bandwidth"),
                            ("lat_p99_ms", "p99 latency (ms)", "compare_latency_p99")):
        log = log_y and key != "lat_p99_ms"
        fig, ax = new_chart("{} vs concurrent jobs".format(unit[0].upper() + unit[1:]),
                            "median of the runs per point",
                            unit + (" (log scale)" if log else ""), xs, log)
        fig.subplots_adjust(top=0.78)
        for color, scan in zip(SERIES, scans):
            draw_series(ax, [p["jobs"] for p in scan["points"]],
                        [p[key] for p in scan["points"]], color, label=scan["label"])
        legend_above(fig, ax)
        finish(fig, ax, os.path.join(outdir, name + ".png"))


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scans", nargs="+", help="result directories of scan_ceph.py")
    parser.add_argument("--compare-dir", help="also write comparison charts here")
    parser.add_argument("--linear-y", action="store_true",
                        help="linear instead of logarithmic y-axis for IOPS and bandwidth")
    args = parser.parse_args()

    scans = [load(d) for d in args.scans]
    for scan in scans:
        plot_scan(scan, not args.linear_y)
    if args.compare_dir:
        #if not 2 <= len(scans) <= 3:
        #    sys.exit("--compare-dir needs 2 or 3 scans (three colors stay distinguishable)")
        plot_compare(scans, args.compare_dir, not args.linear_y)


if __name__ == "__main__":
    main()
