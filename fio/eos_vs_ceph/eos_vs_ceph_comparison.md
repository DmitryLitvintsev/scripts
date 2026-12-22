# EOS vs Ceph: fio comparison

## Summary

- **EOS is faster at low concurrency, Ceph scales much further under load.**
  With 1-4 threads EOS is 3.5-91× faster. Except for random writes, Ceph
  overtakes it from 16, 64 or 128 threads on, depending on the pattern, and
  reaches 1.8-6.5× EOS's highest throughput.
- **EOS's low-concurrency advantage is mostly caching.** These EOS tests did
  not eliminate server-side caching: one thread gets 0.2 ms per 4 KiB random
  read and ~480 MiB/s for 1 MiB sequential reads, which hard disks can't
  deliver.
- **Random writes are the exception: EOS is 16-18× faster at every thread
  count.** Caching explains part of it. The larger part is probably what an
  acknowledged write means: Ceph confirms a write only once it's stored on all
  pieces, and on its 8+2 erasure-coded pool each 4 KiB overwrite costs ~10
  drive operations.
- **Ceph's large-I/O ceiling is higher:** 5.1 GiB/s for reads and 5.3 GiB/s
  for writes, against 2.8 and 0.8 GiB/s for EOS (1.8× and 6.5×).
- **A controlled rerun of EOS would settle it.** Ceph has been tested with a
  method that eliminates caching; the same battery could be run on EOS if the
  setup is reassembled.

## What was compared

| | EOS | Ceph |
|---|---|---|
| Storage | _(to be filled in: storage nodes, drives, network per node, redundancy)_ | 12 hosts, 367 HDDs, 10 GbE per host, 8+2 erasure coding |
| Client | one client | one client, 100 GbE |
| Test | fio, same commands | fio, same commands |

Four access patterns, each over 1 to 2048 threads (fio `numjobs`):

| Pattern | Block size |
|---|---|
| random reads (`randread`) | 4 KiB |
| random writes (`randwrite`) | 4 KiB |
| sequential reads (`read`) | 1 MiB |
| sequential writes (`write`) | 1 MiB |

### Caveats

- **Server-side caching was not eliminated.** The EOS tests were run before
  the cache-eliminating method was developed for Ceph, and the EOS setup no
  longer exists. Ceph was rerun with the exact same commands, so the method
  is the same, but how much the servers cache differs between the systems.
  The comparison is most reliable at high thread counts, where caching
  matters least.
- **Latency is derived, not measured.** The results contain IOPS and MiB/s
  only; mean latency is computed as threads ÷ IOPS, which assumes one I/O in
  flight per thread.
- **The two systems don't guarantee the same thing when they acknowledge a
  write.** Ceph confirms a write once it's on stable storage on all 10 pieces.
  EOS stores each replica as a file on a local file system, so a write may be
  confirmed while it's still in a storage node's page cache. This is our
  reading of the setup, not verified.
- **One run per point,** so single points can be noisy.

## Results

EOS ÷ Ceph at the thread counts both systems ran (above 1: EOS is faster):

| Pattern | 1 thread | 16 | 64 | 128 | 256 | Highest measured |
|---|---|---|---|---|---|---|
| 4 KiB random read (IOPS) | 91× | 11× | 1.3× | **0.14×** | **0.09×** | EOS 28K (32 threads), Ceph 58.5K (2048) |
| 4 KiB random write (IOPS) | 18× | 18× | 16× | 16× | – | EOS 13.6K (128), Ceph 1.6K (256) |
| 1 MiB sequential read (MiB/s) | 13× | 2.2× | 1.0× | **0.79×** | **0.55×** | EOS 2.8 GiB/s (256), Ceph 5.1 GiB/s (256) |
| 1 MiB sequential write (MiB/s) | 5.7× | **0.76×** | **0.26×** | **0.16×** | – | EOS 0.8 GiB/s (4), Ceph 5.3 GiB/s (512) |

The charts below show each pattern as IOPS, MiB/s and mean latency against
the number of threads. Both axes are logarithmic: linear scaling is a
straight line, saturation a bend.

### 4 KiB random reads

EOS starts at 0.2 ms per read (cache hits) and peaks at 28K IOPS with 32
threads. Beyond that its throughput collapses to ~2K IOPS, and latency jumps
to 65-113 ms. Ceph takes ~7-9 ms per read from 2 threads on, as expected
from hard disks, and keeps scaling to 58.5K IOPS at 2048 threads. From 128 threads on, Ceph is
7-11× faster.

![4 KiB random reads: IOPS](fio_randread_iops.png)

![4 KiB random reads: MiB/s](fio_randread_bw.png)

![4 KiB random reads: mean latency](fio_randread_latency.png)

### 4 KiB random writes

EOS is 16-18× faster at every thread count, at 1-9 ms per write against
Ceph's 22-164 ms. Ceph's ceiling is set by erasure coding: each small
overwrite in the 8+2 pool needs ~10 drive operations to read the rest of the
stripe and rewrite its parity, and the write is confirmed only once all pieces
are stored. EOS writes are most likely absorbed by the storage nodes' page
cache (see the caveats).

![4 KiB random writes: IOPS](fio_randwrite_iops.png)

![4 KiB random writes: MiB/s](fio_randwrite_bw.png)

![4 KiB random writes: mean latency](fio_randwrite_latency.png)

### 1 MiB sequential reads

EOS is faster up to 32 threads, levels off at ~2 GiB/s from 4 threads on and
reaches 2.8 GiB/s. Ceph catches up at 64 threads and reaches 5.1 GiB/s,
about 70% of what its storage nodes' network allows for reads (7.5 GiB/s).

![1 MiB sequential reads: IOPS](fio_read_iops.png)

![1 MiB sequential reads: MiB/s](fio_read_bw.png)

![1 MiB sequential reads: mean latency](fio_read_latency.png)

### 1 MiB sequential writes

EOS peaks at 0.8 GiB/s with 4 threads and then stays at ~0.5-0.6 GiB/s, with
latency climbing to 231 ms at 128 threads. Ceph overtakes it at 16 threads and
scales to 5.3 GiB/s at 512 threads, about 80% of what its network allows for
writes (6.6 GiB/s).

![1 MiB sequential writes: IOPS](fio_write_iops.png)

![1 MiB sequential writes: MiB/s](fio_write_bw.png)

![1 MiB sequential writes: mean latency](fio_write_latency.png)

## Next steps

If there is interest, the EOS setup can be reassembled and tested with the
same battery used for Ceph:

- a shared test file several times larger than the storage nodes' combined
  RAM;
- caches dropped on every storage node before each scan;
- warm-up excluded, three repeats per point in shuffled order, and the
  repeats checked for warming trends.

That would give a like-for-like comparison of the two systems, including
latency measured by fio and the effect of their different write guarantees.
