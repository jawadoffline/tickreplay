import java.io.IOException;
import java.io.PrintStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Pattern;

public final class TickReplay {
    private static final String HEADER = "timestamp_ms,symbol,price,quantity";
    private static final String USAGE = """
            Usage: java TickReplay.java [--speed <multiplier|max>] [--report]
                                        [--flush-each] [--discard] [--max-lag-ms <integer>] <trades.csv>
                   java TickReplay.java inspect <trades.csv>""";
    private static final int MAX_LINE_LENGTH = 4096;
    private static final int OUTPUT_BATCH_SIZE = 64 * 1024;
    private static final Pattern INTEGER = Pattern.compile("[0-9]+");
    private static final Pattern SPEED = Pattern.compile("[0-9]{1,9}(?:\\.[0-9]{1,9})?");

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
            if (args.length == 2 && args[0].equals("inspect")) {
                try (var input = new CsvInput(Path.of(args[1]))) {
                    inspect(input, output);
                }
                return 0;
            }
            Settings settings = parseArgs(args);
            try (var input = new CsvInput(settings.path())) {
                if (settings.instrumented()) {
                    var stats = new ReplayStats(settings);
                    replay(input, output, settings, stats);
                    if (settings.report()) {
                        writeLine(errors, stats.json());
                    } else if (stats.overBudget > 0) {
                        errors.println("tickreplay: " + stats.overBudget + " trades exceeded the lag budget");
                    }
                    return stats.overBudget > 0 ? 3 : 0;
                }
                replay(input, output, settings, null);
            }
            return 0;
        } catch (IllegalArgumentException error) {
            errors.println("tickreplay: " + error.getMessage());
            errors.println(USAGE);
            return 2;
        } catch (CharacterCodingException error) {
            errors.println("tickreplay: input is not valid UTF-8");
            return 1;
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
        BigDecimal speed = BigDecimal.ONE;
        boolean report = false;
        boolean discard = false;
        boolean flushEach = false;
        long budgetNanos = -1;
        Path path = null;
        for (int index = 0; index < args.length; index++) {
            String arg = args[index];
            switch (arg) {
                case "--speed" -> speed = parseSpeed(optionValue(args, ++index, arg));
                case "--report" -> report = true;
                case "--discard" -> discard = true;
                case "--flush-each" -> flushEach = true;
                case "--max-lag-ms" -> budgetNanos = parseBudget(optionValue(args, ++index, arg));
                default -> {
                    if (arg.startsWith("-") || path != null) {
                        throw new IllegalArgumentException("unexpected argument " + arg);
                    }
                    path = Path.of(arg);
                }
            }
        }
        if (path == null) {
            throw new IllegalArgumentException("expected a CSV file");
        }
        if (speed == null && budgetNanos >= 0) {
            throw new IllegalArgumentException("--max-lag-ms requires paced replay");
        }
        return new Settings(path, speed, report, discard, flushEach, budgetNanos);
    }

    private static String optionValue(String[] args, int index, String option) {
        if (index >= args.length) {
            throw new IllegalArgumentException("missing value for " + option);
        }
        return args[index];
    }

    private static BigDecimal parseSpeed(String value) {
        if (value.equals("max")) {
            return null;
        }
        if (!SPEED.matcher(value).matches() || new BigDecimal(value).signum() == 0) {
            throw new IllegalArgumentException("speed must be a positive decimal multiplier or max");
        }
        return new BigDecimal(value).stripTrailingZeros();
    }

    private static long parseBudget(String value) {
        try {
            if (INTEGER.matcher(value).matches()) {
                return Math.multiplyExact(Long.parseLong(value), 1_000_000);
            }
        } catch (ArithmeticException | NumberFormatException error) {
            throw new IllegalArgumentException("--max-lag-ms is out of range");
        }
        throw new IllegalArgumentException("--max-lag-ms must be a nonnegative integer");
    }

    private static void replay(CsvInput input, PrintStream output, Settings settings, ReplayStats stats)
            throws IOException, InterruptedException {
        BigDecimal speed = settings.speed();
        long startedAt = 0;
        long target = 0;
        var batch = new OutputBatch(output, settings, stats);
        try {
            while (input.next()) {
                if (input.line == 2) {
                    if (!settings.discard()) {
                        writeLine(output, HEADER);
                    }
                    if (speed != null) {
                        startedAt = System.nanoTime();
                    }
                }
                if (speed != null && input.timestamp != input.previousTimestamp) {
                    batch.flush(startedAt, target);
                    try {
                        target = offsetNanos(input.timestamp - input.firstTimestamp, speed);
                    } catch (ArithmeticException error) {
                        throw lineError(input.line, "replay delay is out of range at this speed");
                    }
                    waitUntil(startedAt, target);
                }
                if (!settings.discard()) {
                    batch.add(input.row, input.line, startedAt, target);
                } else if (stats != null) {
                    stats.recordTrades(input.line, 1, startedAt, target, System.nanoTime());
                }
            }
        } catch (IOException failure) {
            // Preserve the valid prefix of the CSV if a subsequent input row fails.
            try {
                batch.flush(startedAt, target);
            } catch (IOException flushFailure) {
                failure.addSuppressed(flushFailure);
            }
            throw failure;
        }
        batch.flush(startedAt, target);
        if (input.line == 1 && !settings.discard()) {
            writeLine(output, HEADER);
        }
    }

    private static final class OutputBatch {
        private final PrintStream output;
        private final ReplayStats stats;
        private final boolean flushEach;
        private final StringBuilder pending;
        private long firstLine;
        private int rows;

        OutputBatch(PrintStream output, Settings settings, ReplayStats stats) {
            this.output = output;
            this.stats = stats;
            this.flushEach = settings.flushEach();
            this.pending = new StringBuilder(settings.discard() ? 0 : flushEach ? 128 : OUTPUT_BATCH_SIZE);
        }

        void add(String row, long line, long playbackStarted, long target) throws IOException {
            // Validated rows are ASCII, so the character limit also bounds bytes on stdout.
            if (pending.length() + row.length() + 1 > OUTPUT_BATCH_SIZE) {
                flush(playbackStarted, target);
            }
            if (rows == 0) {
                firstLine = line;
            }
            pending.append(row).append('\n');
            rows++;
            if (flushEach) {
                flush(playbackStarted, target);
            }
        }

        void flush(long playbackStarted, long target) throws IOException {
            if (rows == 0) {
                return;
            }
            String text = pending.toString();
            int emitted = rows;
            // Clear before writing so a failed write is never retried on an unknown partial prefix.
            pending.setLength(0);
            rows = 0;
            long writeStarted = stats == null ? 0 : System.nanoTime();
            write(output, text);
            if (stats != null) {
                long finished = System.nanoTime();
                stats.recordFlush(firstLine, emitted, playbackStarted, target, writeStarted, finished);
            }
        }
    }

    private static void inspect(CsvInput input, PrintStream output) throws IOException {
        long rows = 0;
        long ties = 0;
        long maxGap = 0;
        long maxGapLine = 0;
        long bucket = 0;
        long bucketRows = 0;
        long peakRows = 0;
        long peakBucket = 0;
        while (input.next()) {
            if (++rows > 1) {
                long gap = input.timestamp - input.previousTimestamp;
                if (gap == 0) {
                    ties++;
                }
                if (gap > maxGap) {
                    maxGap = gap;
                    maxGapLine = input.line;
                }
            }
            long nextBucket = (input.timestamp - input.firstTimestamp) / 1000;
            if (nextBucket != bucket) {
                bucket = nextBucket;
                bucketRows = 0;
            }
            if (++bucketRows > peakRows) {
                peakRows = bucketRows;
                peakBucket = bucket;
            }
        }
        String format = """
                {"schema_version":1,"rows":%d,"first_timestamp_ms":%s,"last_timestamp_ms":%s,"span_ms":%d,\
                "adjacent_timestamp_ties":%d,"longest_gap_ms":%d,"longest_gap_ends_at_line":%s,\
                "peak_1s_rows":%d,"peak_1s_window_offset_ms":%s}""";
        writeLine(output, format
                .formatted(rows, nullable(rows, input.firstTimestamp), nullable(rows, input.timestamp),
                        input.timestamp - input.firstTimestamp, ties, maxGap, nullable(maxGap, maxGapLine),
                        peakRows, nullable(rows, peakBucket * 1000)));
    }

    private static String nullable(long count, long value) {
        return count == 0 ? "null" : Long.toString(value);
    }

    private static final class CsvInput implements AutoCloseable {
        private final Reader reader;
        private final char[] buffer = new char[16384];
        private final StringBuilder value = new StringBuilder(128);
        private int position;
        private int limit;
        private boolean afterCarriageReturn;
        private long line = 1;
        private String row;
        private long timestamp;
        private long firstTimestamp;
        private long previousTimestamp;

        CsvInput(Path path) throws IOException {
            reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
            try {
                String header = readLine(1);
                if (!HEADER.equals(header) && !("\uFEFF" + HEADER).equals(header)) {
                    throw lineError(1, "expected header " + HEADER);
                }
            } catch (IOException error) {
                try {
                    reader.close();
                } catch (IOException closeError) {
                    error.addSuppressed(closeError);
                }
                throw error;
            }
        }

        boolean next() throws IOException {
            row = readLine(line + 1);
            if (row == null) {
                return false;
            }
            line++;
            previousTimestamp = timestamp;
            timestamp = readTrade(row, line);
            if (line == 2) {
                firstTimestamp = timestamp;
                previousTimestamp = timestamp;
            } else if (timestamp < previousTimestamp) {
                throw lineError(line, "timestamp is earlier than the preceding trade");
            }
            return true;
        }

        private String readLine(long number) throws IOException {
            value.setLength(0);
            while (true) {
                if (position == limit) {
                    limit = reader.read(buffer);
                    position = 0;
                    if (limit < 0) {
                        limit = 0;
                        return value.isEmpty() ? null : value.toString();
                    }
                }
                if (afterCarriageReturn) {
                    afterCarriageReturn = false;
                    if (buffer[position] == '\n') {
                        position++;
                        continue;
                    }
                }
                int start = position;
                while (position < limit && buffer[position] != '\n' && buffer[position] != '\r') {
                    position++;
                }
                if (value.length() + position - start > MAX_LINE_LENGTH) {
                    throw lineError(number, "row exceeds " + MAX_LINE_LENGTH + " characters");
                }
                value.append(buffer, start, position - start);
                if (position < limit) {
                    afterCarriageReturn = buffer[position++] == '\r';
                    return value.toString();
                }
            }
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }

    private static final class ReplayStats {
        private final Settings settings;
        private final long startedAt = System.nanoTime();
        private final Distribution writes = new Distribution();
        private final Distribution lag = new Distribution();
        private long rows;
        private long overBudget;

        ReplayStats(Settings settings) {
            this.settings = settings;
        }

        void recordFlush(long firstLine, int emitted, long playbackStarted, long target,
                         long writeStarted, long finished) {
            writes.record(finished - writeStarted, firstLine, 1);
            recordTrades(firstLine, emitted, playbackStarted, target, finished);
        }

        void recordTrades(long firstLine, int emitted, long playbackStarted, long target, long finished) {
            rows += emitted;
            if (settings.speed() != null) {
                long delay = Math.max(0, finished - playbackStarted - target);
                lag.record(delay, firstLine, emitted);
                if (settings.budgetNanos() >= 0 && delay > settings.budgetNanos()) {
                    overBudget += emitted;
                }
            }
        }

        String json() {
            String speed = settings.speed() == null ? "max" : settings.speed().toPlainString();
            String flushMode = settings.discard() ? "discard" : settings.flushEach() ? "each" : "buffered";
            return """
                    {"schema_version":2,"rows":%d,"speed":"%s","discard":%s,"elapsed_ns":%d,\
                    "flush_mode":"%s","output_flushes":%d,\
                    "lag_budget_ns":%s,"rows_over_budget":%s,"schedule_lag":%s,"output_write":%s}"""
                    .formatted(rows, speed, settings.discard(), System.nanoTime() - startedAt,
                            flushMode, writes.count,
                            settings.budgetNanos() < 0 ? "null" : settings.budgetNanos(),
                            settings.budgetNanos() < 0 ? "null" : overBudget,
                            settings.speed() == null ? "null" : lag.json(),
                            settings.discard() ? "null" : writes.json());
        }
    }

    private static final class Distribution {
        private final long[] buckets = new long[64];
        private long count;
        private long max;
        private long maxLine;

        void record(long value, long line, int samples) {
            buckets[64 - Long.numberOfLeadingZeros(value)] += samples;
            if (count == 0 || value > max) {
                max = value;
                maxLine = line;
            }
            count += samples;
        }

        private long percentile(int percent) {
            if (count == 0) {
                return 0;
            }
            long rank = count / 100 * percent + (count % 100 * percent + 99) / 100;
            long cumulative = 0;
            for (int index = 0; index < buckets.length; index++) {
                cumulative += buckets[index];
                if (cumulative >= rank) {
                    return Math.min(max, (1L << index) - 1);
                }
            }
            throw new IllegalStateException("percentile rank exceeds sample count");
        }

        String json() {
            return """
                    {"p95_upper_ns":%s,"p99_upper_ns":%s,"max_ns":%s,"max_at_line":%s}"""
                    .formatted(nullable(count, percentile(95)), nullable(count, percentile(99)),
                            nullable(count, max), nullable(count, maxLine));
        }
    }

    private static long readTrade(String row, long line) throws IOException {
        int symbolStart = row.indexOf(',') + 1;
        int priceStart = symbolStart == 0 ? 0 : row.indexOf(',', symbolStart) + 1;
        int quantityStart = priceStart == 0 ? 0 : row.indexOf(',', priceStart) + 1;
        if (quantityStart == 0 || row.indexOf(',', quantityStart) >= 0) {
            throw lineError(line, "expected four comma-separated fields");
        }
        long timestamp = readInteger(row, 0, symbolStart - 1, line, "timestamp_ms");
        if (!validSymbol(row, symbolStart, priceStart - 1)) {
            throw lineError(line, "invalid symbol");
        }
        if (!positiveDecimal(row, priceStart, quantityStart - 1)) {
            throw lineError(line, "price must be a positive decimal");
        }
        if (readInteger(row, quantityStart, row.length(), line, "quantity") == 0) {
            throw lineError(line, "quantity must be a positive integer");
        }
        return timestamp;
    }

    private static boolean validSymbol(String row, int start, int end) {
        int length = end - start;
        if (length < 1 || length > 64 || !asciiAlphanumeric(row.charAt(start))) {
            return false;
        }
        for (int index = start + 1; index < end; index++) {
            char symbol = row.charAt(index);
            if (!asciiAlphanumeric(symbol) && symbol != '.' && symbol != '_' && symbol != ':'
                    && symbol != '/' && symbol != '-') {
                return false;
            }
        }
        return true;
    }

    private static boolean asciiAlphanumeric(char value) {
        return (value >= '0' && value <= '9') || (value >= 'A' && value <= 'Z')
                || (value >= 'a' && value <= 'z');
    }

    private static boolean positiveDecimal(String row, int start, int end) {
        boolean decimal = false;
        boolean positive = false;
        for (int index = start; index < end; index++) {
            char digit = row.charAt(index);
            if (digit >= '0' && digit <= '9') {
                positive |= digit != '0';
            } else if (digit == '.' && !decimal && index > start && index < end - 1) {
                decimal = true;
            } else {
                return false;
            }
        }
        return positive;
    }

    private static long readInteger(String row, int start, int end, long line, String field) throws IOException {
        if (start == end) {
            throw lineError(line, field + " must be an unsigned decimal integer");
        }
        for (int index = start; index < end; index++) {
            char digit = row.charAt(index);
            if (digit < '0' || digit > '9') {
                throw lineError(line, field + " must be an unsigned decimal integer");
            }
        }
        try {
            return Long.parseLong(row, start, end, 10);
        } catch (NumberFormatException error) {
            throw lineError(line, field + " exceeds the supported integer range");
        }
    }

    static long offsetNanos(long offsetMillis, BigDecimal speed) {
        if (BigDecimal.ONE.equals(speed)) {
            return Math.multiplyExact(offsetMillis, 1_000_000);
        }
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
        write(output, row + "\n");
    }

    private static void write(PrintStream output, String text) throws IOException {
        output.print(text);
        if (output.checkError()) {
            throw new IOException("could not write replay output");
        }
    }

    private static IOException lineError(long line, String message) {
        return new IOException("line " + line + ": " + message);
    }

    private record Settings(Path path, BigDecimal speed, boolean report, boolean discard, boolean flushEach,
                            long budgetNanos) {
        boolean instrumented() {
            return report || budgetNanos >= 0;
        }
    }
}
