# JVM and memory analysis

## Setup

`-XX:MaxRAMPercentage=80` of a 21 GB container: heap limit 16.8 GB, G1, region size 32 MB,
2 concurrent GC threads, 8 processors. Query memory pool 11.8 GB.

## Measured during the benchmark

Java Flight Recorder, default settings, 150 s while the benchmark ran (26 queries, then 4 clients):

| | Value |
| --- | --- |
| Heap committed / used | 544 MB / 191 MB of 16.8 GB |
| Container memory | 1.29 GB of 20.98 GB |
| Young collections | 8, pauses 11 to 96 ms |
| Old (concurrent cycle) pauses | 4, 34 to 88 ms |
| Full collections | 0 |
| Total GC time since start (jstat, 80 s after start) | 0.283 s |
| Highest JVM user CPU sample | 91% of one sample interval; process CPU load 4% on average at the time of the status call |
| Threads | 251 |
| Peak user memory of one query | 45.3 MB (`x_selective`), 23.7 MB (`x_full`), under 5 MB for all others |

## Where CPU samples fall

1,011 execution samples in 150 s:

| Thread | Samples | What it is |
| --- | --- | --- |
| CData Zendesk driver reader | 237 | the driver parsing API responses |
| HTTP server workers (virtual) | 155 | serialising result pages to the client |
| Query dispatcher | 96 | planning and dispatch |
| VM pause meter | 68 | measurement thread of airlift |
| Async HTTP responses | 43 | |

The single hottest frame is inside the CData driver (72 samples), then string compression in
the JDK (21) and Jackson serialisation of results (11). No frame of a Trino operator is in the top twelve.

## Contention

28 monitor waits. The longest: 234 ms and 195 ms on a lock inside the CData driver, and 157 to
160 ms on `io.trino.operator.DriverFactory` during the run with 4 clients. Neither is large
against queries of 0.4 to 7 s.

## Findings

- **No memory pressure.** The heap in use is about 1% of the limit. No query came near a memory limit, nothing spilled.
- **No leak visible** in this window; it is too short to rule one out. The earlier review fixed
  the paths that kept results of closed workbench tabs.
- **Results are streamed.** JDBC and Salesforce scans hold one page; Salesforce holds one API
  response (2,000 records, or 10,000 rows for Bulk) in memory at a time (L2, L6).
- **GC pauses of up to 96 ms** occur with a heap that is almost empty. With 32 MB regions and a
  small live set they are young collections after start-up. They are 2% to 20% of a 0.5 to 5 s
  query when they hit one, and they hit few. No change is recommended from 150 s of data.
- **Off-heap:** the Databricks driver needs `--add-opens=java.base/java.nio=ALL-UNNAMED` for
  Arrow buffers. Non-heap use was 301 MB (code cache, metaspace); direct memory was not broken down.

## Recommendations

None for JVM settings. The evidence shows a JVM that is idle most of the time: changing the
collector, heap or thread pools would not move any of the measured queries.
