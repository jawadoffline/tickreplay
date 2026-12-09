# TickReplay

Inspect and replay market-data recordings to reproduce timing failures in a local application or CI. Use the same recording to find a burst or quiet period, compare playback with and without a consumer, and fail a build when replay falls behind a timing budget.

## Quick start

Requires **Java 21 or later**. Run from the repository root.

```sh
java TickReplay.java examples/trades.csv
java TickReplay.java --speed 4 examples/trades.csv
java TickReplay.java --speed max examples/trades.csv
```

The default uses the recorded timing. `4` plays four times as fast, `0.5` plays at half speed, and `max` removes intentional delays. The sample contains synthetic trades with a burst, a shared timestamp, and a pause.

TickReplay writes the CSV header and trades as ASCII bytes to standard output. It buffers up to 64 KiB of trade rows to reduce pipe writes. Paced replay flushes each timestamp group before waiting for the next one. Unpaced replay can batch rows across timestamps. Both modes flush the final batch at EOF. Use `--flush-each` to flush every trade as soon as it is processed.

Paced buffered replay can validate and prepare later trades while an earlier batch is waiting or writing. Read-ahead defaults to 2 MiB of reusable batch buffers. For wide bursts, pass `--read-ahead-mib 16` to prepare more of the next burst in advance. The option accepts 1–64 MiB of batch storage in paced buffered mode. `--flush-each`, `--discard`, and unpaced replay read directly without a background reader.

Pipe the stream to a consumer that reads the same schema from standard input.

```sh
java TickReplay.java --speed 2 examples/trades.csv | your-consumer
```

Playback starts when the first trade or batch is ready and the header has been written. Later trades are scheduled relative to that start using a monotonic clock. A slow consumer or OS scheduling can delay delivery. Equal timestamps keep their input order in every mode.

## Investigate a replay that falls behind

1. **Inspect the recording.** This scans and validates every row without waiting for event timestamps. It prints a JSON summary with the time range, adjacent timestamp ties, the longest gap and its ending CSV line, and the busiest fixed one-second window measured from the first trade.

   ```sh
   java TickReplay.java inspect examples/trades.csv
   ```

2. **Measure the replay without the output path.** The report goes to standard error. Use `--speed max` for a scan-throughput baseline or the incident's playback speed to measure scheduling overhead under the same timing.

   ```sh
   java TickReplay.java --discard --report --speed 4 examples/trades.csv
   ```

3. **Run the same input and speed with the application attached.** Use a consumer that reads this CSV schema from standard input. The example uses Bash to preserve the producer's exit status as well as the consumer's.

   ```bash
   set -o pipefail
   java TickReplay.java --report --speed 4 --max-lag-ms 25 examples/trades.csv \
     2> replay-report.json | your-consumer
   ```

   Compare `schedule_lag` across both runs. If lag grows only with the consumer attached and `output_write` grows too, the writer is spending more time in the output path. Read `max_at_line` to locate the worst sample in the recording. Use application-side timestamps or a profiler to measure processing after the consumer has read the row.

### Reports and exit status

`--report` emits one JSON object to standard error after a complete replay. An input or output failure produces a diagnostic instead of a report.

| Field | Meaning |
| --- | --- |
| `rows`, `elapsed_ns` | Trades processed and replay wall time from the start of the scan to the end of the last write. |
| `flush_mode`, `output_flushes` | Output policy and number of trade batches flushed. The CSV header is excluded. |
| `read_ahead_mib` | Reusable read-ahead batch storage in MiB. A value of zero indicates a mode that reads directly. |
| `schedule_lag` | Delay past the scheduled time, counted once per trade at its batch's flush completion. With `--discard`, this samples immediately after waiting. Unpaced playback reports `null`. |
| `output_write` | Time spent writing and flushing one batch to standard output, including library and OS buffering effects. With `--discard`, this reports `null`. |
| `lag_budget_ns`, `rows_over_budget` | The configured lag ceiling and the exact count of trades above it. Both report `null` when no ceiling is configured. |

Replay reports use schema version 2. Each distribution reports approximate p95 and p99 upper bounds, an exact maximum, and the first CSV line of the batch at that maximum. Units are nanoseconds. The histogram uses fixed power-of-two buckets, so a percentile upper bound can be almost twice the actual sample. A replay with zero trades has null samples. The `inspect` report still uses schema version 1.

Exit status is **0** for success, **1** for input or output failure, **2** for invalid arguments, and **3** when a complete paced replay exceeds its configured lag budget on any trade. The budget checks replay timing even when an individual delayed trade eventually succeeds. For a consumer that can stop reading entirely, set a wall-clock timeout in the runner that starts the pipeline.

## Input format

```csv
timestamp_ms,symbol,price,quantity
1760000000000,DEMO-A,102.40,10
1760000000100,DEMO-B,55.10,4
```

- UTF-8 with the exact header shown above. The four fields use literal commas with no quoting, spaces, or blank rows. Each line can contain up to 4,096 characters.
- Use nonnegative integer timestamps in milliseconds, ordered from earliest to latest. The gaps drive playback and the timestamp values pass through unchanged.
- Symbols begin with a letter or digit and may contain ASCII letters, digits, dots, underscores, colons, slashes, or hyphens, up to 64 characters.
- Prices use positive plain decimals. Quantities use positive integers. Both timestamps and quantities fit in a signed 64-bit integer.
- Speed multipliers use up to nine digits before and after the optional decimal point.

Rows are validated as they are read. If a row is invalid, TickReplay reports its line number to standard error. Trades already delivered stay delivered. Run `inspect` before attaching a consumer if you want the entire file validated first. TickReplay reads one row at a time with bounded input buffers and fixed-size statistics.

## Build and test

```sh
javac -Xlint:all -Werror -d build/classes TickReplay.java
jar --create --file build/tickreplay.jar --main-class TickReplay -C build/classes . -C . LICENSE
java -jar build/tickreplay.jar inspect examples/trades.csv

javac -Xlint:all -Werror -d build/tests TickReplay.java tests/TickReplayTest.java tests/ReplayLoadTest.java
java -cp build/tests TickReplayTest
java -Xmx32m -cp build/tests ReplayLoadTest
```

The load check creates a synthetic million-row recording, scans it, and verifies that a replay emits every row under a 32 MiB Java heap cap. GitHub Actions runs the checks on Linux and Windows.

## License

[MIT](LICENSE)
