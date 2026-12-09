# TickReplay

Replay a trade CSV as a timed stream from your terminal. Use the same input to reproduce a burst, test a consumer after a quiet period, or demo a market-data application offline.

## Quick start

Requires **Java 21 or later**. Run from the repository root.

```sh
java TickReplay.java examples/trades.csv
java TickReplay.java --speed 4 examples/trades.csv
java TickReplay.java --speed max examples/trades.csv
```

The default uses the recorded timing. `4` plays four times as fast, `0.5` plays at half speed, and `max` removes intentional delays. The sample contains synthetic trades with a burst, a shared timestamp, and a pause.

TickReplay writes the CSV header and trades to standard output, flushing each line. Pipe the stream to a consumer that reads the same schema from standard input.

```sh
java TickReplay.java --speed 2 examples/trades.csv | your-consumer
```

The first trade is emitted immediately after opening and validating the input. Later trades are scheduled relative to that first trade using a monotonic clock. A slow consumer or OS scheduling can delay delivery. Equal timestamps keep their input order in every mode.

## Input format

```csv
timestamp_ms,symbol,price,quantity
1760000000000,DEMO-A,102.40,10
1760000000100,DEMO-B,55.10,4
```

- UTF-8 with the exact header shown above. The four fields use literal commas with no quoting, spaces, or blank rows.
- Use nonnegative integer timestamps in milliseconds, ordered from earliest to latest. The gaps drive playback and the timestamp values pass through unchanged.
- Symbols begin with a letter or digit and may contain ASCII letters, digits, dots, underscores, colons, slashes, or hyphens, up to 64 characters.
- Prices use positive plain decimals. Quantities use positive integers. Both timestamps and quantities fit in a signed 64-bit integer.
- Speed multipliers use up to nine digits before and after the optional decimal point.

Rows are validated as they are read. If a row is invalid, TickReplay reports the line number to standard error and exits with status 1. Trades already delivered stay delivered. For a preflight check, run with `--speed max` and discard standard output. Usage errors exit with status 2.

## Run the checks

```sh
javac -Xlint:all -d build TickReplay.java tests/TickReplayTest.java
java -cp build TickReplayTest
```

## License

[MIT](LICENSE)
