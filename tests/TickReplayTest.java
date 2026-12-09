import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class TickReplayTest {
    private static final String HEADER = "timestamp_ms,symbol,price,quantity\n";
    private static final String FIRST = "1760000000000,DEMO-A,102.400,10\n";
    private static final String SECOND = "1760000000000,DEMO-B,0.01,4\n";

    public static void main(String[] args) throws Exception {
        check(TickReplay.offsetNanos(125, new BigDecimal("2.5")) == 50_000_000, "faster");
        check(TickReplay.offsetNanos(125, new BigDecimal("0.5")) == 250_000_000, "slower");
        check(TickReplay.offsetNanos(3, new BigDecimal("7")) == 428_571, "sub-nanosecond rounding");

        Result max = run("\uFEFF" + HEADER + FIRST + SECOND, "--speed", "max");
        check(max.status == 0 && max.out.equals(HEADER + FIRST + SECOND) && max.err.isEmpty(),
                "BOM, tied timestamps and exact row preservation");
        Result paced = run(HEADER + FIRST + SECOND);
        check(paced.status == 0 && paced.out.equals(max.out), "default playback");
        String third = "1760000000001,DEMO-A,123.45,1\n";
        var grouped = new TracingOutput();
        Result groupedResult = run(HEADER + FIRST + SECOND + third, grouped, "--report");
        check(groupedResult.status == 0 && grouped.writes.equals(List.of(HEADER, FIRST + SECOND, third))
                && groupedResult.err.contains("\"schema_version\":2")
                && groupedResult.err.contains("\"flush_mode\":\"buffered\",\"output_flushes\":2,\"read_ahead_mib\":2"),
                "paced replay flushes before the next timestamp and at EOF");
        Result largerWindow = run(HEADER + FIRST + SECOND + third, "--report", "--read-ahead-mib", "16");
        check(largerWindow.status == 0 && largerWindow.out.equals(HEADER + FIRST + SECOND + third)
                && largerWindow.err.contains("\"output_flushes\":2,\"read_ahead_mib\":16"),
                "read-ahead budget only changes capacity");
        var immediate = new TracingOutput();
        Result immediateResult = run(HEADER + FIRST + SECOND + third, immediate, "--report", "--flush-each");
        check(immediateResult.status == 0 && immediate.writes.equals(List.of(HEADER, FIRST, SECOND, third))
                && immediateResult.err.contains("\"flush_mode\":\"each\",\"output_flushes\":3"),
                "flush-each writes each trade separately");
        var unpaced = new TracingOutput();
        Result unpacedResult = run(HEADER + FIRST + SECOND + third, unpaced, "--report", "--speed", "max");
        check(unpacedResult.status == 0 && unpaced.writes.equals(List.of(HEADER, FIRST + SECOND + third)),
                "unpaced batches can include more than one timestamp");
        var large = new TracingOutput();
        String largeBurst = FIRST.repeat(80_000);
        Result largeResult = run(HEADER + largeBurst, large, "--report");
        check(largeResult.status == 0 && large.writes.size() > 2
                && large.writes.stream().allMatch(chunk -> chunk.length() <= 64 * 1024 && chunk.endsWith("\n"))
                && String.join("", large.writes).equals(HEADER + largeBurst), "large bursts split at line boundaries");
        Result headerOnly = run(HEADER.replace("\n", "\r\n"));
        check(headerOnly.status == 0 && headerOnly.out.equals(HEADER), "header-only CRLF recording");

        Result unordered = run(HEADER + FIRST + "0,DEMO-A,1,1\n", "--speed", "max");
        check(unordered.status == 1 && unordered.out.equals(HEADER + FIRST)
                && unordered.err.contains("line 3: timestamp"), "out-of-order input");
        Result aheadFailure = run(HEADER + FIRST + SECOND + "1760000000000,X,0,1\n", "--report");
        check(aheadFailure.status == 1 && aheadFailure.out.equals(HEADER + FIRST + SECOND)
                && aheadFailure.err.contains("line 4: price") && !aheadFailure.err.contains("schema_version"),
                "paced read-ahead flushes the valid prefix before reporting an invalid row");
        Result malformed = run(HEADER + "0,DEMO-A,0,1\n", "--speed", "max");
        check(malformed.status == 1 && malformed.out.isEmpty()
                && malformed.err.contains("line 2: price"), "invalid first row");
        String maxSymbol = "x" + "A".repeat(63);
        String validSymbols = HEADER + "0,9.a_Z:/-1,1,1\n0," + maxSymbol + ",1,1\n";
        Result symbolCheck = run(validSymbols, "--speed", "max");
        check(symbolCheck.status == 0 && symbolCheck.out.equals(validSymbols), "accepted symbol alphabet and length");
        for (String invalid : new String[]{"", ".SYM", "SYM#", "A\u00E9", maxSymbol + "0"}) {
            Result invalidSymbol = run(HEADER + "0," + invalid + ",1,1\n", "--speed", "max");
            check(invalidSymbol.status == 1 && invalidSymbol.err.contains("line 2: invalid symbol"),
                    "invalid symbol: " + invalid);
        }
        Result overflow = run(HEADER + "0,DEMO-A,1,1\n9223372036854775807,DEMO-A,1,1\n");
        check(overflow.status == 1 && overflow.err.contains("line 3: replay delay"), "delay overflow");
        String integerLimits = HEADER + "0000009223372036854775807,X,1,9223372036854775807\n";
        Result limits = run(integerLimits, "--speed", "max");
        check(limits.status == 0 && limits.out.equals(integerLimits), "64-bit integer boundaries and leading zeros");
        Result quantityOverflow = run(HEADER + "0,X,1,9223372036854775808\n", "--speed", "max");
        check(quantityOverflow.status == 1 && quantityOverflow.err.contains("quantity exceeds"),
                "out-of-range quantity");
        Result invalidOverflow = run(HEADER + "92233720368547758080x,X,1,1\n", "--speed", "max");
        check(invalidOverflow.status == 1 && invalidOverflow.err.contains("timestamp_ms must be an unsigned"),
                "non-digit following overflowing prefix");
        Result badHeader = run("");
        check(badHeader.status == 1 && badHeader.err.contains("line 1: expected header"), "missing header");
        Result badSpeed = run(HEADER, "--speed", "0.0");
        check(badSpeed.status == 2 && badSpeed.out.isEmpty()
                && badSpeed.err.contains("positive decimal multiplier"), "zero speed");
        check(run(HEADER + FIRST, "--speed", "max", "--max-lag-ms", "5").status == 2,
                "unpaced playback has no lag budget");
        for (String size : new String[]{"0", "65", "-1", "2.5", "99999999999999"}) {
            check(run(HEADER, "--read-ahead-mib", size).status == 2, "invalid read-ahead budget " + size);
        }
        for (String[] flags : new String[][]{{"--speed", "max"}, {"--discard"}, {"--flush-each"}}) {
            var options = new ArrayList<>(List.of(flags));
            options.addAll(List.of("--read-ahead-mib", "16"));
            Result incompatible = run(HEADER, options.toArray(String[]::new));
            check(incompatible.status == 2 && incompatible.err.contains("requires paced buffered replay"),
                    "read-ahead only applies to paced buffered replay");
        }
        Result inspect = inspect(HEADER + "0,DEMO-A,1,1\r\n"
                + "5,DEMO-A,1,1\r\n5,DEMO-A,1,1\r\n1000,DEMO-A,1,1");
        check(inspect.status == 0 && inspect.err.isEmpty() && inspect.out.equals(
                """
                {"schema_version":1,"rows":4,"first_timestamp_ms":0,"last_timestamp_ms":1000,\
                "span_ms":1000,"adjacent_timestamp_ties":1,"longest_gap_ms":995,"longest_gap_ends_at_line":5,\
                "peak_1s_rows":3,"peak_1s_window_offset_ms":0}
                """), "recording profile includes burst, tie and gap location");
        Result emptyInspect = inspect(HEADER);
        check(emptyInspect.status == 0 && emptyInspect.out.contains("\"first_timestamp_ms\":null"),
                "empty profile has no first timestamp");
        String boundaryRow = "0,X,1,1\r\n";
        String boundaryInput = HEADER + boundaryRow.repeat(2000) + "0,X,2,1";
        Result splitBuffer = inspect(boundaryInput);
        check(splitBuffer.status == 0 && splitBuffer.out.contains("\"rows\":2001"),
                "rows continue across input buffers");
        Result splitReplay = run(boundaryInput, "--speed", "max");
        check(splitReplay.status == 0 && splitReplay.out.equals(boundaryInput.replace("\r\n", "\n") + "\n"),
                "replay copies split rows and an unterminated final row");
        int nearBoundary = (16384 - HEADER.length() - 8) / boundaryRow.length();
        String separatorPrefix = HEADER + boundaryRow.repeat(nearBoundary) + "0,X," + "1".repeat(32) + ",1";
        Result splitValid = run(separatorPrefix, "--speed", "max");
        check(splitValid.status == 0 && splitValid.out.equals(separatorPrefix.replace("\r\n", "\n") + "\n"),
                "field separators on both sides of a refill");
        Result splitSeparators = run(separatorPrefix + ",2", "--speed", "max");
        check(splitSeparators.status == 1 && splitSeparators.err.contains("expected four comma-separated fields"),
                "extra field after buffer refill");
        String lineEndsAtBuffer = "0,X," + "1".repeat(4045) + ",1\r\n";
        // Place the CR at the end of the first 16 KiB reader chunk.
        int finalPriceDigits = 16384 - HEADER.length() - 4 * lineEndsAtBuffer.length() - 7;
        Result splitCrLf = inspect(HEADER + lineEndsAtBuffer.repeat(4)
                + "0,X," + "1".repeat(finalPriceDigits) + ",1\r\n0,X,1,1");
        check(splitCrLf.status == 0 && splitCrLf.out.contains("\"rows\":6"), "CRLF across a buffer boundary");
        Result tooLong = inspect(HEADER + "1".repeat(50_000));
        check(tooLong.status == 1 && tooLong.err.contains("line 2: row exceeds"), "bounded record length");
        String maxRow = "0,X," + "1".repeat(4090) + ",1";
        Result maxLength = run(HEADER + maxRow, "--speed", "max");
        check(maxLength.status == 0 && maxLength.out.equals(HEADER + maxRow + "\n"), "maximum row length at EOF");
        Result discard = run(HEADER + FIRST + SECOND, "--speed", "max", "--report", "--discard");
        check(discard.status == 0 && discard.out.isEmpty() && discard.err.contains("\"rows\":2")
                && discard.err.contains("\"schedule_lag\":null,\"output_write\":null"), "dry-run report");

        var delayed = new ByteArrayOutputStream();
        Result lagged = run(HEADER + FIRST + SECOND, new OutputStream() {
            @Override
            public void write(int value) {
                delayed.write(value);
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                try {
                    Thread.sleep(30);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IOException(error);
                }
                delayed.write(bytes, offset, length);
            }
        }, "--report", "--max-lag-ms", "1");
        check(lagged.status == 3 && delayed.toString(StandardCharsets.UTF_8).equals(HEADER + FIRST + SECOND)
                && lagged.err.contains("\"rows_over_budget\":2")
                && lagged.err.contains("\"output_flushes\":1")
                && lagged.err.contains("\"schedule_lag\":{"), "budget failure reports after streaming all rows");
        Result brokenPipe = run(HEADER + FIRST, new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("closed");
            }
        }, "--report");
        check(brokenPipe.status == 1 && brokenPipe.err.contains("could not write replay output"),
                "closed consumer reports a write failure");
        int[] writes = {0};
        Result failedBatch = run(HEADER + largeBurst, new OutputStream() {
            @Override
            public void write(int value) {
                throw new AssertionError("expected one write per batch");
            }

            @Override
            public void write(byte[] bytes, int offset, int length) throws IOException {
                if (++writes[0] == 2) throw new IOException("closed after header");
            }
        }, "--report");
        check(failedBatch.status == 1 && writes[0] == 2
                && failedBatch.err.contains("could not write replay output")
                && !failedBatch.err.contains("schema_version"), "failed batch is not retried");

        System.out.println("All TickReplay checks passed.");
    }

    private static Result run(String input, String... options) throws Exception {
        return run(input, new ByteArrayOutputStream(), options);
    }

    private static Result inspect(String input) throws Exception {
        return run(input, new ByteArrayOutputStream(), "inspect");
    }

    private static Result run(String input, OutputStream output, String... options) throws Exception {
        return run(input, new PrintStream(output), output, options);
    }

    private static Result run(String input, TracingOutput output, String... options) throws Exception {
        return run(input, output, OutputStream.nullOutputStream(), options);
    }

    private static Result run(String input, PrintStream stream, OutputStream output, String... options) throws Exception {
        Path file = Files.createTempFile("tickreplay-test-", ".csv");
        try {
            Files.writeString(file, input);
            String[] args = new String[options.length + 1];
            System.arraycopy(options, 0, args, 0, options.length);
            args[options.length] = file.toString();

            var err = new ByteArrayOutputStream();
            int status = TickReplay.run(args, stream, new PrintStream(err));
            String stdout = output instanceof ByteArrayOutputStream bytes ? bytes.toString(StandardCharsets.UTF_8) : "";
            return new Result(status, stdout, err.toString(StandardCharsets.UTF_8));
        } finally {
            Files.delete(file);
        }
    }

    private static void check(boolean passed, String description) {
        if (!passed) {
            throw new AssertionError(description);
        }
    }

    private record Result(int status, String out, String err) {}

    private static final class TracingOutput extends PrintStream {
        final List<String> writes = new ArrayList<>();

        TracingOutput() {
            super(OutputStream.nullOutputStream());
        }

        @Override
        public void write(byte[] bytes, int offset, int length) {
            writes.add(new String(bytes, offset, length, StandardCharsets.US_ASCII));
        }
    }
}
