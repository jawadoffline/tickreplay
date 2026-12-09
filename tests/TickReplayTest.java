import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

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
        Result headerOnly = run(HEADER.replace("\n", "\r\n"));
        check(headerOnly.status == 0 && headerOnly.out.equals(HEADER), "header-only CRLF recording");

        Result unordered = run(HEADER + FIRST + "0,DEMO-A,1,1\n", "--speed", "max");
        check(unordered.status == 1 && unordered.out.equals(HEADER + FIRST)
                && unordered.err.contains("line 3: timestamp"), "out-of-order input");
        Result malformed = run(HEADER + "0,DEMO-A,0,1\n", "--speed", "max");
        check(malformed.status == 1 && malformed.out.isEmpty()
                && malformed.err.contains("line 2: price"), "invalid first row");
        Result overflow = run(HEADER + "0,DEMO-A,1,1\n9223372036854775807,DEMO-A,1,1\n");
        check(overflow.status == 1 && overflow.err.contains("line 3: replay delay"), "delay overflow");
        Result badHeader = run("");
        check(badHeader.status == 1 && badHeader.err.contains("line 1: expected header"), "missing header");
        Result badSpeed = run(HEADER, "--speed", "0.0");
        check(badSpeed.status == 2 && badSpeed.out.isEmpty()
                && badSpeed.err.contains("positive decimal multiplier"), "zero speed");

        System.out.println("All TickReplay checks passed.");
    }

    private static Result run(String input, String... options) throws Exception {
        Path file = Files.createTempFile("tickreplay-test-", ".csv");
        try {
            Files.writeString(file, input);
            String[] args = new String[options.length + 1];
            System.arraycopy(options, 0, args, 0, options.length);
            args[options.length] = file.toString();

            var out = new ByteArrayOutputStream();
            var err = new ByteArrayOutputStream();
            int status = TickReplay.run(args, new PrintStream(out), new PrintStream(err));
            return new Result(status, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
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
}
