import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Pattern;

public final class TickReplay {
    private static final String HEADER = "timestamp_ms,symbol,price,quantity";
    private static final String USAGE = "Usage: java TickReplay.java [--speed <multiplier|max>] <trades.csv>";
    private static final Pattern INTEGER = Pattern.compile("[0-9]+");
    private static final Pattern DECIMAL = Pattern.compile("[0-9]+(?:\\.[0-9]+)?");
    private static final Pattern SPEED = Pattern.compile("[0-9]{1,9}(?:\\.[0-9]{1,9})?");
    private static final Pattern SYMBOL = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/-]{0,63}");

    public static void main(String[] args) {
        int status = run(args, System.out, System.err);
        if (status != 0) {
            System.exit(status);
        }
    }

    static int run(String[] args, PrintStream output, PrintStream errors) {
        if (args.length == 1 && args[0].equals("--help")) {
            output.println(USAGE);
            return 0;
        }

        try {
            Settings settings = parseArgs(args);
            try (BufferedReader input = Files.newBufferedReader(settings.path(), StandardCharsets.UTF_8)) {
                replay(input, output, settings.speed());
            }
            return 0;
        } catch (IllegalArgumentException error) {
            errors.println("tickreplay: " + error.getMessage());
            errors.println(USAGE);
            return 2;
        } catch (IOException error) {
            errors.println("tickreplay: " + error.getMessage());
            return 1;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            errors.println("tickreplay: interrupted");
            return 130;
        }
    }

    private static Settings parseArgs(String[] args) {
        if (args.length == 1 && !args[0].startsWith("-")) {
            return new Settings(Path.of(args[0]), BigDecimal.ONE);
        }
        if (args.length != 3 || !args[0].equals("--speed") || args[2].startsWith("-")) {
            throw new IllegalArgumentException("expected a CSV file and optional replay speed");
        }
        if (args[1].equals("max")) {
            return new Settings(Path.of(args[2]), null);
        }
        if (!SPEED.matcher(args[1]).matches() || new BigDecimal(args[1]).signum() == 0) {
            throw new IllegalArgumentException("speed must be a positive decimal multiplier or max");
        }
        return new Settings(Path.of(args[2]), new BigDecimal(args[1]));
    }

    private static void replay(BufferedReader input, PrintStream output, BigDecimal speed)
            throws IOException, InterruptedException {
        String header = input.readLine();
        if (!HEADER.equals(header) && !("\uFEFF" + HEADER).equals(header)) {
            throw lineError(1, "expected header " + HEADER);
        }

        long firstTimestamp = 0;
        long previousTimestamp = 0;
        long startedAt = 0;
        boolean firstTrade = true;
        String row;
        for (long line = 2; (row = input.readLine()) != null; line++) {
            long timestamp = readTrade(row, line);
            if (firstTrade) {
                firstTimestamp = timestamp;
                startedAt = System.nanoTime();
                firstTrade = false;
                writeLine(output, HEADER);
            } else if (timestamp < previousTimestamp) {
                throw lineError(line, "timestamp is earlier than the preceding trade");
            }
            if (speed != null) {
                long target;
                try {
                    target = offsetNanos(timestamp - firstTimestamp, speed);
                } catch (ArithmeticException error) {
                    throw lineError(line, "replay delay is out of range at this speed");
                }
                waitUntil(startedAt, target);
            }
            writeLine(output, row);
            previousTimestamp = timestamp;
        }
        if (firstTrade) {
            writeLine(output, HEADER);
        }
    }

    private static long readTrade(String row, long line) throws IOException {
        String[] fields = row.split(",", -1);
        if (fields.length != 4) {
            throw lineError(line, "expected four comma-separated fields");
        }
        long timestamp = readInteger(fields[0], line, "timestamp_ms");
        if (!SYMBOL.matcher(fields[1]).matches()) {
            throw lineError(line, "invalid symbol");
        }
        if (!DECIMAL.matcher(fields[2]).matches() || new BigDecimal(fields[2]).signum() == 0) {
            throw lineError(line, "price must be a positive decimal");
        }
        if (readInteger(fields[3], line, "quantity") == 0) {
            throw lineError(line, "quantity must be a positive integer");
        }
        return timestamp;
    }

    private static long readInteger(String value, long line, String field) throws IOException {
        if (INTEGER.matcher(value).matches()) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException error) {
                throw lineError(line, field + " exceeds the supported integer range");
            }
        }
        throw lineError(line, field + " must be an unsigned decimal integer");
    }

    static long offsetNanos(long offsetMillis, BigDecimal speed) {
        return BigDecimal.valueOf(offsetMillis).movePointRight(6)
                .divide(speed, 0, RoundingMode.DOWN).longValueExact();
    }

    private static void waitUntil(long startedAt, long target) throws InterruptedException {
        long remaining;
        while ((remaining = target - (System.nanoTime() - startedAt)) > 0) {
            Thread.sleep(Duration.ofNanos(remaining));
        }
    }

    private static void writeLine(PrintStream output, String row) throws IOException {
        output.print(row + "\n");
        if (output.checkError()) {
            throw new IOException("could not write replay output");
        }
    }

    private static IOException lineError(long line, String message) {
        return new IOException("line " + line + ": " + message);
    }

    private record Settings(Path path, BigDecimal speed) {}
}
