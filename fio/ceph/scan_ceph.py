#!/usr/bin/env python3
"""Scan read or write performance of a file system over the number of fio jobs.

Two modes:
  shared file (recommended):  --filename FILE --size 4T
      all jobs read random blocks of one large file, so every job count uses
      the same working set. Make it several times larger than the caches
      involved (OSD BlueStore caches, drive caches).
  per-job files:              --dir DIR --size 2G
      each job reads its own file of --size; the working set grows with the
      number of jobs (small job counts can be served from cache).

Mixed random reads and writes (--rw randrw, --rwmixread percent reads) work
like randwrite; results are reported for both directions.

Random overwrites (--rw randwrite) of an existing shared file, e.g. the read
test file (its contents are destroyed, its size kept; it is never deleted):
  python3 scan_ceph.py --rw randwrite --bs 4k --filename .../rand_4T --size 4T \
      --threads 1,2,4,8,16,32,64,128,256,512,1024 --repeat 3 --shuffle --runtime 120

Sequential writes (--rw write), and random writes with --dir, use per-job
files: every job writes its own new file, deleted again after each run (unless
--keep-files), so every run writes freshly allocated space:
  python3 scan_ceph.py --rw write --bs 4M --dir /mnt/ceph/storernd/litvinse/tests/write_scan \
      --size 512G --threads 1,2,4,8,16,32,64,128 --repeat 3 --shuffle --settle 60
  (--size is only an upper bound per file here; a run stops after --runtime)

Sequential reads (--rw read) of a shared file give every job its own
contiguous slice of it (--size / jobs), so the jobs never read the same data;
each run starts at a random point in the first half of the slices, so runs
don't re-read (possibly cached) data of earlier runs:
  python3 scan_ceph.py --rw read --bs 4M --filename .../rand_4T --size 4T \
      --threads 1,2,4,8,16,32,64,128,256 --repeat 3 --shuffle \
      --before-run "ceph tell osd.* cache drop" --settle 10

Read tests: create the test data first, let the cluster settle, then scan:
  python3 scan_ceph.py --filename /mnt/ceph/storernd/litvinse/tests/rand_4T --size 4T --layout
  python3 scan_ceph.py --filename /mnt/ceph/storernd/litvinse/tests/rand_4T --size 4T \\
      --repeat 3 --shuffle --before-run "ceph tell osd.* cache drop" --settle 10

For every run the script records IOPS, bandwidth and completion latency
(mean, p50, p99, p99.9). Results go to a new directory (default scan_<timestamp>/):
  fio_<jobs>j_r<repeat>.json   raw fio output of every run
  summary.json                 one record per run (rewritten after every run)
  summary.txt                  the tables printed at the end
  settings.json                the options used
  command_line.txt             the command line of the scan
  commands.txt                 the exact fio command of every run
  scan_ceph.py                 a copy of this script as it was run
"""

import argparse
import json
import os
import random
import shlex
import shutil
import statistics
import subprocess
import sys
import time

DEFAULT_THREADS = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024]
JOB_NAME = "ceph-rand-read"
SIZE_UNITS = {"": 1, "K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40, "P": 1 << 50}


def parse_size(text):
    """fio-style size (base 1024): '4T', '2G', '512M', '4096'."""
    value = text.strip().upper().rstrip("IB")
    unit = value[-1] if value and value[-1] in SIZE_UNITS else ""
    number = value[:-1] if unit else value
    try:
        return int(float(number) * SIZE_UNITS[unit])
    except ValueError:
        raise argparse.ArgumentTypeError("invalid size {!r}".format(text))


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--filename",
                        help="shared test file read by all jobs (shared-file mode)")
    target.add_argument("--dir", default="/mnt/ceph/storernd/litvinse/tests/thread_scan",
                        help="directory for per-job files (default: %(default)s)")
    parser.add_argument("--size", default="2G",
                        help="shared file size, or file size per job (default: %(default)s)")
    parser.add_argument("--layout", action="store_true",
                        help="only create the test data, then exit")
    parser.add_argument("--layout-jobs", type=int, default=16,
                        help="parallel writers for --layout of a shared file, each filling "
                             "its own part (default: %(default)s)")
    parser.add_argument("--threads", default=",".join(map(str, DEFAULT_THREADS)),
                        help="comma-separated job counts (default: %(default)s)")
    parser.add_argument("--runtime", type=int, default=60,
                        help="measured seconds per run (default: %(default)s)")
    parser.add_argument("--ramp", type=int, default=10,
                        help="seconds at the start of a run not measured (default: %(default)s)")
    parser.add_argument("--repeat", type=int, default=1,
                        help="runs per job count (default: %(default)s)")
    parser.add_argument("--shuffle", action="store_true",
                        help="run the (jobs, repeat) combinations in random order")
    parser.add_argument("--before-run", metavar="CMD",
                        help='shell command run before every measurement, '
                             'e.g. "ceph tell osd.* cache drop"')
    parser.add_argument("--allow-before-run-failure", action="store_true",
                        help="continue the scan when --before-run fails (default: stop, "
                             "since e.g. a failed cache drop invalidates the measurement)")
    parser.add_argument("--settle", type=int, default=0,
                        help="seconds to wait after --before-run (default: %(default)s)")
    parser.add_argument("--rw", default="randread",
                        choices=["randread", "read", "write", "randwrite", "randrw"],
                        help="I/O pattern (default: %(default)s)")
    parser.add_argument("--rwmixread", type=int, default=50,
                        help="randrw: percentage of reads (default: %(default)s)")
    parser.add_argument("--keep-files", action="store_true",
                        help="writes: keep the written files instead of deleting them "
                             "after each run")
    parser.add_argument("--bs", default="4k",
                        help="read size, e.g. 4k, 1M, 4M (default: %(default)s)")
    parser.add_argument("--ba",
                        help="alignment of the random offsets, e.g. 4M to read at object "
                             "boundaries (default: the read size)")
    parser.add_argument("--ioengine", default="psync",
                        help="fio ioengine, e.g. libaio (default: %(default)s)")
    parser.add_argument("--iodepth", type=int, default=1,
                        help="outstanding I/Os per job, with an async ioengine "
                             "(default: %(default)s)")
    parser.add_argument("--outdir",
                        help="results directory (default: scan_<timestamp>)")
    args = parser.parse_args()
    args.threads = [int(t) for t in args.threads.split(",") if t.strip()]
    args.size_bytes = parse_size(args.size)
    args.ba = args.ba or args.bs
    args.writes = args.rw in ("write", "randwrite", "randrw")
    args.mixed = args.rw == "randrw"
    if not 0 < args.rwmixread < 100:
        parser.error("--rwmixread must be between 1 and 99")
    # only per-job files are ever deleted, never a shared --filename
    args.unlink = args.writes and not args.filename and not args.keep_files
    if args.rw == "write" and args.filename:
        parser.error("sequential writes need per-job files (--dir): sequential writers "
                     "sharing one file would all start at offset 0 and overwrite each other")
    if args.writes and args.layout:
        parser.error("--layout is for read tests; writes create their own files")
    if parse_size(args.ba) < parse_size(args.bs) or parse_size(args.ba) % parse_size(args.bs):
        parser.error("--ba must be a multiple of --bs")

    parent = os.path.dirname(os.path.abspath(args.filename)) if args.filename else args.dir
    if not os.path.isdir(parent):
        parser.error("directory {} does not exist".format(parent))
    if args.filename and not args.layout:
        actual = os.path.getsize(args.filename) if os.path.exists(args.filename) else 0
        if actual < args.size_bytes:
            parser.error("{} is missing or smaller than --size {} (create it with --layout); "
                         "fio would otherwise write it during the measurement".format(
                             args.filename, args.size))
    return args


def target_options(args, jobs):
    """fio options selecting the test data."""
    if args.filename and args.rw == "read":
        # sequential readers of a shared file: each job reads its own contiguous
        # slice (job i starts at i * slice), not all the same data from offset 0.
        # Every run starts at a random point in the first half of the slices, so
        # runs don't re-read what earlier runs read (and may still be cached).
        align = parse_size(args.ba)
        part = args.size_bytes // jobs
        part -= part % align                      # slices start on --ba boundaries
        start = random.randrange(0, part // 2 // align + 1) * align
        return ["--filename={}".format(args.filename),
                "--offset={}".format(start),
                "--size={}".format(part - start),       # stay inside the job's own slice
                "--offset_increment={}".format(part)]
    if args.filename:
        return ["--filename={}".format(args.filename),
                "--size={}".format(args.size),
                "--norandommap",          # no per-job block map for a huge shared file
                "--randrepeat=0"]         # different random offsets in every job
    return ["--directory={}".format(args.dir), "--size={}".format(args.size)]


def layout(args):
    """Create the test data with large sequential writes."""
    if args.filename:
        # each writer fills its own contiguous part of the file
        part = args.size_bytes // args.layout_jobs
        part -= part % (4 << 20)                  # whole 4 MiB writes
        if part * args.layout_jobs != args.size_bytes:
            sys.exit("--size must be a multiple of {} x 4M for --layout-jobs {}".format(
                args.layout_jobs, args.layout_jobs))
        cmd = ["fio", "--name=layout", "--filename={}".format(args.filename),
               "--numjobs={}".format(args.layout_jobs), "--size={}".format(part),
               "--offset_increment={}".format(part), "--rw=write", "--bs=4M",
               "--ioengine=psync", "--direct=1", "--thread=0", "--end_fsync=1",
               "--group_reporting"]
        what = "{} of {} with {} writers".format(args.filename, args.size, args.layout_jobs)
    else:
        jobs = max(args.threads)
        cmd = ["fio", "--name={}".format(JOB_NAME), "--directory={}".format(args.dir),
               "--size={}".format(args.size), "--numjobs={}".format(jobs),
               "--thread=0", "--create_only=1"]
        what = "{} files of {} in {}".format(jobs, args.size, args.dir)
    print("Creating {} ...".format(what), flush=True)
    started = time.time()
    res = subprocess.run(cmd)
    if res.returncode != 0:
        sys.exit("layout failed (fio exit {})".format(res.returncode))
    print("Done in {:.0f} s. Let the cluster settle before scanning.".format(
        time.time() - started))


def fio_command(args, jobs):
    return ["fio", "--name={}".format(JOB_NAME)] + target_options(args, jobs) + [
        "--rw={}".format(args.rw),
    ] + (["--rwmixread={}".format(args.rwmixread)] if args.mixed else []) + [
        "--bs={}".format(args.bs),
        "--ioengine={}".format(args.ioengine),
        "--iodepth={}".format(args.iodepth),
        "--direct=1",                       # bypass the client page cache
        "--runtime={}".format(args.runtime),
        "--ramp_time={}".format(args.ramp),  # job start-up is not measured
        "--time_based",
        "--group_reporting",
        "--output-format=json",
        "--numjobs={}".format(jobs),
        "--thread=0",
        "--ba={}".format(args.ba),          # alignment of the random offsets
        "--random_generator=tausworthe64",  # 64-bit offsets for large files
    ] + (["--fallocate=none"] if args.writes else []) \
      + (["--unlink=1"] if args.unlink else [])


def before_run(args):
    """Run --before-run; return its exit status (None if there is none)."""
    if not args.before_run:
        return None
    res = subprocess.run(args.before_run, shell=True, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, universal_newlines=True)
    if res.returncode != 0:
        print("  {}: --before-run exited {}:\n{}".format(
            "WARNING" if args.allow_before_run_failure else "ERROR",
            res.returncode, res.stdout.strip()[-2000:]), file=sys.stderr)
        if not args.allow_before_run_failure:
            sys.exit("stopping the scan: --before-run failed (use --allow-before-run-failure "
                     "to continue anyway); results so far are in the results directory")
    if args.settle:
        time.sleep(args.settle)
    return res.returncode


def percentile(clat, p):
    """Completion latency percentile in ms; p as in fio's JSON keys, e.g. '99.000000'."""
    value = clat.get("percentile", {}).get(p)
    return value / 1e6 if value is not None else float("nan")


def run_once(args, jobs, repeat, outdir):
    """Run fio once; return a result record, or None if fio failed."""
    before_run_exit = before_run(args)
    started = time.time()
    cmd = fio_command(args, jobs)
    with open(os.path.join(outdir, "commands.txt"), "a") as f:
        f.write("# jobs={} repeat={}\n{}\n".format(jobs, repeat, " ".join(map(shlex.quote, cmd))))
    res = subprocess.run(cmd, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, universal_newlines=True)
    elapsed = time.time() - started
    if res.returncode != 0:
        print("  fio failed (exit {}):\n{}".format(res.returncode, res.stderr.strip()),
              file=sys.stderr)
        return None
    try:
        data = json.loads(res.stdout)
        job = data["jobs"][0]
        directions = ["read", "write"] if args.mixed else ["write" if args.writes else "read"]
        stats = {d: job[d] for d in directions}
    except (ValueError, KeyError, IndexError) as exc:
        print("  cannot parse fio output: {}\n{}".format(exc, res.stderr.strip()),
              file=sys.stderr)
        return None

    with open(os.path.join(outdir, "fio_{}j_r{}.json".format(jobs, repeat)), "w") as f:
        json.dump(data, f, indent=2)

    def lat(d, p):
        clat = stats[d].get("clat_ns", {})
        return clat.get("mean", float("nan")) / 1e6 if p == "mean" else percentile(clat, p)

    ios = {d: stats[d].get("total_ios", 0) for d in directions}
    record = {
        "jobs": jobs,
        "repeat": repeat,
        "start": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(started)),
        "rw": args.rw,
        "bs": args.bs,
        "ba": args.ba,
        "iodepth": args.iodepth,
        "iops": sum(stats[d]["iops"] for d in directions),
        "bandwidth_mib": sum(stats[d]["bw"] for d in directions) / 1024,   # fio: KiB/s
        # mean over all I/Os; percentiles: per direction, the worse one when mixed
        "lat_mean_ms": sum(lat(d, "mean") * ios[d] for d in directions)
        / max(1, sum(ios.values())),
        "lat_p50_ms": max(lat(d, "50.000000") for d in directions),
        "lat_p99_ms": max(lat(d, "99.000000") for d in directions),
        "lat_p999_ms": max(lat(d, "99.900000") for d in directions),
        "elapsed_s": round(elapsed, 1),
        "before_run_exit": before_run_exit,      # None: no --before-run; 0: succeeded
    }
    if args.mixed:
        record["rwmixread"] = args.rwmixread
        for d in directions:
            record[d + "_iops"] = stats[d]["iops"]
            record[d + "_lat_mean_ms"] = lat(d, "mean")
            record[d + "_lat_p99_ms"] = lat(d, "99.000000")
    return record


def runs_table(results):
    if "read_iops" in results[0]:
        return mixed_runs_table(results)
    lines = ["{:>6} {:>3}  {:>8} {:>10} {:>9} {:>9} {:>9} {:>9} {:>9}".format(
        "jobs", "run", "start", "IOPS", "MiB/s", "mean ms", "p50 ms", "p99 ms", "p99.9 ms"),
        "-" * 84]
    for r in sorted(results, key=lambda r: (r["jobs"], r["repeat"])):
        lines.append(
            "{:>6} {:>3}  {:>8} {:>10.1f} {:>9.2f} {:>9.2f} {:>9.2f} {:>9.2f} {:>9.2f}".format(
                r["jobs"], r["repeat"], r["start"][-8:], r["iops"], r["bandwidth_mib"],
                r["lat_mean_ms"], r["lat_p50_ms"], r["lat_p99_ms"], r["lat_p999_ms"]))
    return "\n".join(lines)


def mixed_runs_table(results):
    lines = ["{:>6} {:>3}  {:>8} {:>10} {:>9} {:>9} {:>9} {:>9} {:>9}".format(
        "jobs", "run", "start", "IOPS", "MiB/s", "rd IOPS", "wr IOPS", "rd p99", "wr p99"),
        "-" * 84]
    for r in sorted(results, key=lambda r: (r["jobs"], r["repeat"])):
        lines.append(
            "{:>6} {:>3}  {:>8} {:>10.1f} {:>9.2f} {:>9.1f} {:>9.1f} {:>9.2f} {:>9.2f}".format(
                r["jobs"], r["repeat"], r["start"][-8:], r["iops"], r["bandwidth_mib"],
                r["read_iops"], r["write_iops"], r["read_lat_p99_ms"], r["write_lat_p99_ms"]))
    return "\n".join(lines)


def median_table(results):
    if "read_iops" in results[0]:
        return mixed_median_table(results)
    lines = ["Median of the repeats (min - max):",
             "{:>6} {:>4}  {:>25}  {:>9}  {:>21}".format(
                 "jobs", "runs", "IOPS", "MiB/s", "p99 ms"),
             "-" * 74]
    for jobs in sorted({r["jobs"] for r in results}):
        rs = [r for r in results if r["jobs"] == jobs]
        iops = [r["iops"] for r in rs]
        p99 = [r["lat_p99_ms"] for r in rs]
        lines.append("{:>6} {:>4}  {:>9.1f} ({:>6.0f} - {:>6.0f})  {:>9.2f}  "
                     "{:>7.2f} ({:>5.1f} - {:>5.1f})".format(
                         jobs, len(rs), statistics.median(iops), min(iops), max(iops),
                         statistics.median(r["bandwidth_mib"] for r in rs),
                         statistics.median(p99), min(p99), max(p99)))
    return "\n".join(lines)


def mixed_median_table(results):
    lines = ["Median of the repeats (min - max), p99 latency in ms:",
             "{:>6} {:>4}  {:>25}  {:>9}  {:>9} {:>9}  {:>7} {:>7}".format(
                 "jobs", "runs", "IOPS", "MiB/s", "rd IOPS", "wr IOPS", "rd p99", "wr p99"),
             "-" * 86]
    for jobs in sorted({r["jobs"] for r in results}):
        rs = [r for r in results if r["jobs"] == jobs]
        iops = [r["iops"] for r in rs]

        def med(key):
            return statistics.median(r[key] for r in rs)
        lines.append("{:>6} {:>4}  {:>9.1f} ({:>6.0f} - {:>6.0f})  {:>9.2f}  {:>9.1f} {:>9.1f}  "
                     "{:>7.1f} {:>7.1f}".format(
                         jobs, len(rs), statistics.median(iops), min(iops), max(iops),
                         med("bandwidth_mib"), med("read_iops"), med("write_iops"),
                         med("read_lat_p99_ms"), med("write_lat_p99_ms")))
    return "\n".join(lines)


def main():
    args = parse_args()
    if args.layout:
        layout(args)
        return

    outdir = args.outdir or time.strftime("scan_%Y%m%d_%H%M%S")
    os.makedirs(outdir, exist_ok=True)
    with open(os.path.join(outdir, "settings.json"), "w") as f:
        json.dump(vars(args), f, indent=2)
    # for reproducing the scan later: the exact script and command line used
    shutil.copy2(os.path.abspath(__file__), os.path.join(outdir, "scan_ceph.py"))
    with open(os.path.join(outdir, "command_line.txt"), "w") as f:
        f.write(" ".join(map(shlex.quote, [sys.executable] + sys.argv)) + "\n")

    plan = [(jobs, repeat) for jobs in args.threads for repeat in range(1, args.repeat + 1)]
    if args.shuffle:
        random.shuffle(plan)

    results = []
    for number, (jobs, repeat) in enumerate(plan, 1):
        print("[{}/{}] numjobs={} run {}/{} ...".format(
            number, len(plan), jobs, repeat, args.repeat), flush=True)
        result = run_once(args, jobs, repeat, outdir)
        if result:
            results.append(result)
            if args.mixed:
                print("  {:.1f} IOPS (read {:.1f}, write {:.1f}), {:.2f} MiB/s, "
                      "p99 read {:.2f} ms, write {:.2f} ms".format(
                          result["iops"], result["read_iops"], result["write_iops"],
                          result["bandwidth_mib"], result["read_lat_p99_ms"],
                          result["write_lat_p99_ms"]), flush=True)
            else:
                print("  {:.1f} IOPS, {:.2f} MiB/s, mean {:.2f} ms, p99 {:.2f} ms".format(
                    result["iops"], result["bandwidth_mib"], result["lat_mean_ms"],
                    result["lat_p99_ms"]), flush=True)
        # keep partial results if the scan is interrupted later
        with open(os.path.join(outdir, "summary.json"), "w") as f:
            json.dump(results, f, indent=2)

    if not results:
        sys.exit("no successful runs")
    pattern = {"randread": "Random reads", "read": "Sequential reads",
               "write": "Sequential writes", "randwrite": "Random writes",
               "randrw": "Mixed random reads/writes ({}% reads)".format(args.rwmixread)}[args.rw]
    header = "{} of {} aligned to {}, {} I/O(s) in flight per job".format(
        pattern, args.bs, args.ba, args.iodepth)
    text = header + "\n\n" + runs_table(results) + "\n\n" + median_table(results)
    print("\n" + text)
    with open(os.path.join(outdir, "summary.txt"), "w") as f:
        f.write(text + "\n")
    print("\nResults in {}/".format(outdir))


if __name__ == "__main__":
    main()
