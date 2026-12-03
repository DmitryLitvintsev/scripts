# CephFS performance tests: summary

Pool `cephfs.myfs.storernd`: 8+2 erasure coding on 367 HDD OSDs across 12 hosts,
each host with one shared 10 GbE link. One test client, 100 GbE, kernel CephFS
mount. fio with O_DIRECT, one I/O in flight per job, 1 to 2048 concurrent
jobs, 3 repeats per point (median reported). Details, commands and method:
`ceph_fio_tests_detailed.md`.

Each test below has three charts (IOPS, MiB/s, p99 latency) against the number
of concurrent jobs, with all block sizes of that test in one chart. Colors
follow the block size throughout: 4k blue, 1M orange, 4M green, and 1M aligned only to 1 MiB
1M yellow dashed. Both axes are logarithmic, so linear scaling is a straight
line and saturation a bend.

## Headline

- **Small random I/O is limited by the HDDs.** 4 KiB random reads reach ~63K
  IOPS (~80K estimated ceiling). Random writes are **~13× slower** (~6K IOPS),
  because each small overwrite in an 8+2 pool costs ~10 drive operations.
- **Large I/O is limited by the OSD nodes' 10 GbE network.** With erasure
  coding, each byte crosses the node links ~2× (2.125× for writes, 1.875× for
  reads), capping the pool at **~5.6-5.9 GiB/s for writes and ~6.7 GiB/s for
  4 MiB reads (~50-57 Gbit/s)** for all clients together. The client's own
  100 GbE path was verified at ~98 Gbit/s.
- **A 100 Gbit/s aggregate goal can't be met** with this network: the
  theoretical maximum is ~56 Gbit/s for writes and ~64 Gbit/s for reads (see
  below for how these are obtained).
- **Under heavy load, latency tails reach seconds,** with isolated stalls of
  10-17 s.

## How the theoretical maxima are obtained

**Network (large I/O).** Each OSD node has one 10 GbE link, shared by client
traffic and the OSDs' own traffic. The 12 nodes together can therefore move
12 × 10 = **120 Gbit/s into the nodes and 120 Gbit/s out of them**. With 8+2
erasure coding, each object is split into 8 data pieces and 2 parity pieces of
1/8 of its size each, stored on 10 different nodes. One of those nodes, the
object's *primary*, handles the client:

- **Writing B bytes:** the client sends B to the primary. The primary keeps one
  piece and sends the other 9 (9 × B/8) to the other nodes. Traffic **into** the
  nodes is B + 9/8 B = **2.125 B**, so the client-visible write maximum is
  120 ÷ 2.125 ≈ **56 Gbit/s (6.6 GiB/s)**.
- **Reading B bytes:** the primary fetches 7 data pieces (7 × B/8) from other
  nodes (it holds the 8th itself), then sends all B to the client. Traffic
  **out of** the nodes is 7/8 B + B = **1.875 B**, so the read maximum is
  120 ÷ 1.875 ≈ **64 Gbit/s (7.5 GiB/s)**.

These maxima apply to **all clients together**, so adding clients or faster
client links can't raise them. Measured throughput reached 80-91% of them; the
rest is protocol overhead and uneven load across nodes. The derivation in full
is in section 5 of the detailed report.

**Drives (small random I/O).** These ceilings are estimates from the
measurements, not from hardware specifications:
- **~80K IOPS for 4 KiB random reads:** a saturation curve (IOPS = max × N /
  (N + N½)) fitted through the measured 1024- and 2048-job points.
- **~6K IOPS for 4 KiB random writes:** each small overwrite costs ~10 drive
  operations (~7 reads to recompute the stripe's parity, plus 3 writes), and
  367 HDDs sustain ~55-60K operations per second in total. The measured plateau
  of 6.1K agrees.

## Cache effects

The first measurements were cache-assisted: up to 5× too fast at low job
counts, and faster with every repeat. The final tests eliminate this with:

- `--direct=1`: no client page cache or read-ahead;
- **one 4 TiB test file shared by all jobs:** several times the combined OSD
  and drive caches, and the same working set for every job count;
- different random offsets per job (`--randrepeat=0`);
- OSD caches emptied before each scan (`ceph tell osd.* cache drop`);
- warm-up excluded (`--ramp_time`), runs in shuffled order, 3 repeats per point;
- sequential reads: a separate slice per job;
- sequential writes: fresh files every run, deleted afterwards.

**Result:** the repeats agree within ±2-5%, and single-read latency matches HDD
physics (~13 ms). Checking each scan's repeats in time order confirmed this,
with **one exception: the sequential reads.** Their repeats re-read the same
data (the per-run random start was added only later), and later repeats were
up to 1.7× faster at low job counts. Their low-count numbers are therefore
optimistic. Their ceilings are network-bound and unaffected.

## Scope

- **All large I/O was aligned** (4 MiB, or 1 MiB for some 1 MiB reads), so no
  read or write crossed an object boundary. Large I/O at arbitrary offsets,
  which touches two objects and for writes forces a parity read-modify-write on
  both, is **not covered** and likely slower, especially for writes.
- **O_DIRECT** with one I/O in flight per job, **one client**, **one pool**, on
  a cluster shared with another group.

## Results per test

| Test | One job | Ceiling | Limited by |
|---|---|---|---|
| **randread 4 KiB** | 74 IOPS, 13.5 ms | ~63K IOPS at 2048 jobs (~80K est.) | HDDs |
| **randread 1 MiB** (4M- / 1M-aligned) | 41 / 37 MiB/s, 24.5 / 27 ms | ~6.0 / ~4.9 GiB/s at 512 | network + drives |
| **randread 4 MiB** (aligned) | 117 MiB/s, 34 ms | ~6.65 GiB/s at 128-256 | network |
| **read** (sequential) 4 MiB | ~176 MiB/s, 23 ms (uncached est.) | ~6.8 GiB/s at 128-256 | network |
| **read** (sequential) 1 MiB | ~50 MiB/s, 20 ms (uncached est.) | ~5.8 GiB/s at 256 | network + drives |
| **write** (sequential) 4 MiB | 93 MiB/s, 43 ms | ~5.6 GiB/s at 256 | network |
| **write** (sequential) 1 MiB | 58 MiB/s, 17 ms | ~5.75 GiB/s at 1024 | network |
| **randwrite 4 KiB** | 30 IOPS, 33 ms | ~6.1K IOPS at 512-1024 | HDDs (~10 ops per write) |
| **randwrite 4 MiB** (aligned) | 117 MiB/s, 34 ms | ~5.9 GiB/s at 256 | network |
| **randrw 4 KiB, 50/50** | 37 IOPS, 27 ms | ~12.8K IOPS at 1024 | HDDs |

### randread
- **4 KiB:** scales linearly to ~128 jobs (~12K IOPS at ~10 ms), then saturates
  gradually: 51K IOPS at 1024 jobs (20 ms mean, 117 ms p99), 63K at 2048 (32 ms,
  263 ms).
- **1 MiB:** every read touches all 8 data drives, so it takes ~2× a 4 KiB
  read. Aligned to 4 MiB, it reaches ~6 GiB/s at 512 jobs, limited by the
  network with the drives also busy. **Aligned only to 1 MiB** it is
  15-20% slower (~4.9 GiB/s at 512, still rising). The cause is open: aligned
  reads only touch the first quarter of each object (a 1 TiB working set, close
  to the OSD caches' size), and the scans ran an hour apart. The 1M-aligned
  result is the conservative one.
- **4 MiB:** whole-object reads take ~34 ms (117 MiB/s per job), ~2.9× more
  efficient per byte than 1 MiB. They reach **~6.65 GiB/s**, ~89% of the
  network limit, at 128-256 jobs. Beyond that, only latency grows (p99 up to
  ~7 s).

![Random reads: IOPS](ceph_fio_figures/summary/randread_iops.png)

![Random reads: MiB/s](ceph_fio_figures/summary/randread_bandwidth.png)

![Random reads: p99 latency](ceph_fio_figures/summary/randread_latency.png)

### read (sequential)
- **Somewhat faster than random at low load,** by less than the medians
  suggest (they include cache hits from re-reading the same data). Comparing the
  first, least-cached repeats: 1 MiB ~50 against 37-41 MiB/s for one job
  (~1.2-1.3×); 4 MiB ~1.5× for one job, about equal at 2-4 jobs. Consecutive
  reads stay within one object, so the drives' read-ahead helps somewhat.
- **The same ceilings as random reads:** ~6.8 GiB/s for 4 MiB, ~5.8 GiB/s for
  1 MiB. These are network-bound and not inflated by cache. Beyond saturation,
  only latency grows (p99 4.5-8.7 s at 1024 jobs).
- **A clean rerun** with the random start per run would give uncached
  low-count numbers.

![Sequential reads: IOPS](ceph_fio_figures/summary/read_iops.png)

![Sequential reads: MiB/s](ceph_fio_figures/summary/read_bandwidth.png)

![Sequential reads: p99 latency](ceph_fio_figures/summary/read_latency.png)

### write (sequential)
- Both block sizes reach the ~5.6-5.75 GiB/s network ceiling. Writes are
  acknowledged only when all 10 pieces are stored, so p99 is ~250 ms even with
  one writer.
- Beyond saturation (2048 writers), throughput drops and latency jumps.
- Stalls of up to ~17 s appeared, likely caused by background deletion of test
  files from earlier runs.

![Sequential writes: IOPS](ceph_fio_figures/summary/write_iops.png)

![Sequential writes: MiB/s](ceph_fio_figures/summary/write_bandwidth.png)

![Sequential writes: p99 latency](ceph_fio_figures/summary/write_latency.png)

### randwrite
- **4 KiB:** the weak spot of the pool. ~6K IOPS at most, 33 ms per write at
  low load, and p99 2.2 s at 1024 jobs.
- **4 MiB aligned:** whole-object overwrites without the small-write penalty.
  They behave like sequential writes (~5.9 GiB/s), and a single writer is even
  faster (117 MiB/s).
- Past 256 writers only latency grows, with p99 up to ~10 s.

![Random writes: IOPS](ceph_fio_figures/summary/randwrite_iops.png)

![Random writes: MiB/s](ceph_fio_figures/summary/randwrite_bandwidth.png)

![Random writes: p99 latency](ceph_fio_figures/summary/randwrite_latency.png)

### randrw (50/50)
- **~13K IOPS in total,** with the writes at their pure-write limit (~6.4K).
- **Reads suffer from the writers:** read p99 is 1.7× (64 jobs) to 4.6× (1024
  jobs) worse than in a read-only workload.

![Mixed random reads/writes 50/50: IOPS](ceph_fio_figures/summary/randrw_iops.png)

![Mixed random reads/writes 50/50: MiB/s](ceph_fio_figures/summary/randrw_bandwidth.png)

![Mixed random reads/writes 50/50: p99 latency](ceph_fio_figures/summary/randrw_latency.png)

## Comparisons across access patterns

The charts above compare block sizes within one access pattern. These compare
access patterns where the difference makes a point.

**Small writes cost ~13× more than small reads.** 4k random reads keep scaling
to ~63K IOPS, while random writes stall at ~6K and the 50/50 mix at ~13K. In
the mix, the writes set the pace.

![4k random reads, writes and 50/50 mix: IOPS](ceph_fio_figures/compare_4k/compare_iops.png)

**Writes hurt tail latency, also for readers.** Random writes reach p99 of
seconds at high load, and the 50/50 mix stays well above pure reads.

![4k random reads, writes and 50/50 mix: p99 latency](ceph_fio_figures/compare_4k/compare_latency_p99.png)

**1M reads: alignment and access order.** Aligned to 4M, random 1M reads are
15-20% faster than reads aligned only to 1 MiB (cause open, see the detailed report 3.2).
Sequential 1M reads are faster still at low job counts, but partly because of
cache hits; their uncached advantage is ~1.2-1.3× for one job. At high load,
all three hit the same network ceiling.

![1M reads: 4M-aligned, 1M-aligned and sequential](ceph_fio_figures/compare_reads_1M/compare_bandwidth.png)

**4M reads: random and sequential converge.** Sequential 4M reads are faster
at one job (~1.5×, uncached), about equal at 2-4 jobs, and reach the same
~6.7-6.8 GiB/s network ceiling.

![4M reads: random and sequential](ceph_fio_figures/compare_reads_4M/compare_bandwidth.png)

**Large writes share one ceiling.** 4M and 1M sequential and 4M random writes
all level off at ~5.6-5.9 GiB/s, the network limit for writes (6.6 GiB/s).

![Large writes: 4M and 1M sequential, 4M random aligned](ceph_fio_figures/compare_writes/compare_bandwidth.png)

## Conclusions / todo

- **Prefer large,  I/O (4 MiB, whole objects), and sequential access.** On this pool, partial objects and small writes are
  expensive, and 4 MiB reads deliver ~2.9× more data per drive operation than
  1 MiB reads.
- **Keep small random writes off this pool,** or expect ~6K IOPS in total, with
  slow reads alongside.
- **Faster large I/O needs network changes on the OSD nodes:** ≥25 GbE, or a
  separate cluster network. Faster clients won't help.
- **Still to do:** metadata (mdtest), buffered I/O, a two-client confirmation,
  intermediate block sizes, long sustained writes, a clean sequential-read rerun,
  an interleaved 4M-/1M-aligned 1M read test, and unaligned (object-crossing)
  4 MiB reads and writes.
