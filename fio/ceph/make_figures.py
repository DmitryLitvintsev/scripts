"""Charts for the CephFS fio report, from ~/claude/ceph_fio, using plot_scan.py."""
import contextlib, io, os, sys
sys.path.insert(0, os.path.expanduser("~/claude"))
import plot_scan as ps

R = os.path.expanduser("~/claude/ceph_fio")
OUT = os.path.expanduser("~/claude/ceph_fio_figures")
SCANS = {  # name: (results directory, chart label)
    "randread_4k":           ("randread/scan_4k_merged",         "4k random reads"),
    "randread_1M_aligned":   ("randread/scan_1M_ba4M",           "1M random reads, 4M-aligned"),
    "randread_1M_unaligned": ("randread/scan_1M_ba4M_unaligned", "1M random reads, 1M-aligned"),
    "randread_4M":           ("randread/scan_4M_ba4M",           "4M random reads, aligned"),
    "seqread_4M":            ("read/scan_seqread_4M",            "4M sequential reads"),
    "seqread_1M":            ("read/scan_seqread_1M",            "1M sequential reads"),
    "seqwrite_4M":           ("write/scan_write_4M",             "4M sequential writes"),
    "seqwrite_1M":           ("write/scan_write_1M",             "1M sequential writes"),
    "randwrite_4k":          ("randwrite/scan_randwrite_4k",     "4k random writes"),
    "randwrite_4M":          ("randwrite/scan_randwrite_4M",     "4M random writes, aligned"),
    "randrw_4k":             ("randrw/scan_randrw_4k_50",        "4k mixed random reads/writes 50/50"),
}
COMPARE = {  # name: scans (at most 3, the validated colors)
    "compare_4k":          ["randread_4k", "randwrite_4k", "randrw_4k"],
    "compare_reads_4M":    ["randread_4M", "seqread_4M"],
    "compare_reads_1M":    ["randread_1M_aligned", "randread_1M_unaligned", "seqread_1M"],
    "compare_writes":      ["seqwrite_4M", "seqwrite_1M", "randwrite_4M"],
}
loaded = {}
for name, (d, label) in SCANS.items():
    with contextlib.redirect_stdout(io.StringIO()):     # plot_scan.load() prints a debug line
        scan = ps.load(os.path.join(R, d))
    scan["label"] = label
    scan["dir"] = os.path.join(OUT, name)
    os.makedirs(scan["dir"], exist_ok=True)
    with contextlib.redirect_stdout(io.StringIO()):
        ps.plot_scan(scan, True)
    loaded[name] = scan
for name, members in COMPARE.items():
    with contextlib.redirect_stdout(io.StringIO()):
        ps.plot_compare([loaded[m] for m in members], os.path.join(OUT, name), True)
for root, _, files in sorted(os.walk(OUT)):
    for f in sorted(files):
        print(os.path.relpath(os.path.join(root, f), OUT))


# ---- Summary report: three charts per test pattern, all block sizes combined ----
# Colors follow the block size in every chart (palette slots 1-4, light mode);
# slot 4 (yellow) is drawn dashed as a second cue.
BS_STYLE = {"4k": ("#2a78d6", "-"), "1M": ("#eb6834", "-"), "4M": ("#1baf7a", "-"),
            "1M unaligned": ("#eda100", "--")}
PATTERNS = {  # pattern: (title, [(scan name, legend label, style key)], note)
    "randread":  ("Random reads",
                  [("randread_4k", "4k", "4k"), ("randread_1M_aligned", "1M, 4M-aligned", "1M"),
                   ("randread_1M_unaligned", "1M, 1M-aligned", "1M unaligned"),
                   ("randread_4M", "4M, aligned", "4M")], ""),
    "read":      ("Sequential reads",
                  [("seqread_1M", "1M", "1M"), ("seqread_4M", "4M", "4M")],
                  "; low job counts partly cache-assisted"),
    "write":     ("Sequential writes",
                  [("seqwrite_1M", "1M", "1M"), ("seqwrite_4M", "4M", "4M")], ""),
    "randwrite": ("Random writes",
                  [("randwrite_4k", "4k", "4k"), ("randwrite_4M", "4M, aligned", "4M")], ""),
}
SUMMARY = os.path.join(OUT, "summary")
os.makedirs(SUMMARY, exist_ok=True)


def line(ax, xs, ys, color, style, label):
    ax.plot(xs, ys, color=color, linestyle=style, linewidth=2, solid_joinstyle="round",
            marker="o", markersize=8, markerfacecolor=color, markeredgecolor=ps.SURFACE,
            markeredgewidth=2, label=label, zorder=3)


def legend(fig, ax):
    """One row under the subtitle; long samples so solid and dashed lines differ."""
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper left", bbox_to_anchor=(0.105, 0.885),
               ncol=len(labels), handlelength=3.2, columnspacing=1.6, borderaxespad=0)


def pattern_chart(path, title, subtitle, ylabel, series, key):
    xs_all = sorted({p["jobs"] for s, _, _ in series for p in loaded[s]["points"]})
    fig, ax = ps.new_chart(title, subtitle, ylabel + " (log scale)", xs_all, log_y=True)
    fig.subplots_adjust(top=0.78)
    for name, label, style in series:
        color, dash = BS_STYLE[style]
        pts = loaded[name]["points"]
        line(ax, [p["jobs"] for p in pts], [p[key] for p in pts], color, dash, label)
    legend(fig, ax)
    ps.finish(fig, ax, path)


for pattern, (title, series, note) in PATTERNS.items():
    sub = "median of 3 repeats per point" + note
    pattern_chart(os.path.join(SUMMARY, pattern + "_iops.png"), title + ": IOPS vs concurrent jobs",
                  sub, "IOPS", series, "iops")
    pattern_chart(os.path.join(SUMMARY, pattern + "_bandwidth.png"), title + ": MiB/s vs concurrent jobs",
                  sub, "MiB/s", series, "bandwidth_mib")
    pattern_chart(os.path.join(SUMMARY, pattern + "_latency.png"), title + ": p99 latency vs concurrent jobs",
                  sub, "p99 latency (ms)", series, "lat_p99_ms")

# mixed 50/50 (one block size): total, reads and writes
import json, statistics
runs = json.load(open(os.path.join(R, SCANS["randrw_4k"][0], "summary.json")))
xs = sorted({r["jobs"] for r in runs})


def med(key):
    return [statistics.median(r[key] for r in runs if r["jobs"] == j) for j in xs]


MIX = [("total", "#2a78d6", "-"), ("reads = writes (each)", "#eb6834", "-"),
       ("read", "#eb6834", "-"), ("write", "#1baf7a", "-")]
sub = "4k, 50% reads; median of 3 repeats per point"
for kind, ylabel, keys in (
        ("iops", "IOPS", {"total": "iops", "reads = writes (each)": "read_iops"}),
        ("latency", "p99 latency (ms)", {"read": "read_lat_p99_ms", "write": "write_lat_p99_ms"})):
    fig, ax = ps.new_chart("Mixed random reads/writes: {} vs concurrent jobs".format(
        "IOPS" if kind == "iops" else "p99 latency"), sub, ylabel + " (log scale)", xs, log_y=True)
    fig.subplots_adjust(top=0.78)
    for label, color, dash in MIX:
        if label in keys:
            line(ax, xs, med(keys[label]), color, dash, label)
    legend(fig, ax)
    ps.finish(fig, ax, os.path.join(SUMMARY, "randrw_" + kind + ".png"))
fig, ax = ps.new_chart("Mixed random reads/writes: MiB/s vs concurrent jobs", sub,
                       "MiB/s (log scale)", xs, log_y=True)
line(ax, xs, med("bandwidth_mib"), "#2a78d6", "-", "total")
ps.finish(fig, ax, os.path.join(SUMMARY, "randrw_bandwidth.png"))
print("summary charts:", " ".join(sorted(os.listdir(SUMMARY))))
