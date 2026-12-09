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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.regex.Pattern;

public final class TickReplay {
    private static final String HEADER = "timestamp_ms,symbol,price,quantity";
    private static final byte[] CSV_HEADER = (HEADER + "\n").getBytes(StandardCharsets.US_ASCII);
    private static final String USAGE = """
            Usage: java TickReplay.java [--speed <multiplier|max>] [--report]
                                        [--flush-each] [--discard] [--max-lag-ms <integer>]
                                        [--read-ahead-mib <1-64>] <trades.csv>
                   java TickReplay.java inspect <trades.csv>""";
    private static final int MAX_LINE_LENGTH = 4096;
    private static final int OUTPUT_BATCH_SIZE = 64 * 1024;
    private static final int DEFAULT_READ_AHEAD_MIB = 2;
    private static final int MAX_READ_AHEAD_MIB = 64;
    private static final int BATCHES_PER_MIB = (1024 * 1024) / OUTPUT_BATCH_SIZE;
    private static final Pattern INTEGER = Pattern.compile("[0-9]+");
    private static final Pattern SPEED = Pattern.compile("[0-9]{1,9}(?:\\.[0-9]{1,9})?");
    private static final byte SYMBOL_PUNCTUATION = 1;
    private static final byte SYMBOL_ALPHANUMERIC = 2;
    private static final byte[] SYMBOL_KIND = symbolKinds();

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
        int requestedReadAheadMiB = 0;
        long budgetNanos = -1;
        Path path = null;
        for (int index = 0; index < args.length; index++) {
            String arg = args[index];
            switch (arg) {
                case "--speed" -> speed = parseSpeed(optionValue(args, ++index, arg));
                case "--report" -> report = true;
                case "--discard" -> discard = true;
                case "--flush-each" -> flushEach = true;
                case "--read-ahead-mib" -> requestedReadAheadMiB = parseReadAhead(optionValue(args, ++index, arg));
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
        boolean canReadAhead = speed != null && !discard && !flushEach;
        if (!canReadAhead && requestedReadAheadMiB != 0) {
            throw new IllegalArgumentException("--read-ahead-mib requires paced buffered replay");
        }
        int readAheadMiB = 0;
        if (canReadAhead) readAheadMiB = requestedReadAheadMiB == 0 ? DEFAULT_READ_AHEAD_MIB : requestedReadAheadMiB;
        return new Settings(path, speed, report, discard, flushEach, budgetNanos, readAheadMiB);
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

    private static int parseReadAhead(String value) {
        try {
            if (INTEGER.matcher(value).matches()) {
                int mib = Integer.parseInt(value);
                if (mib >= 1 && mib <= MAX_READ_AHEAD_MIB) return mib;
            }
        } catch (NumberFormatException outOfRange) {
            // All malformed sizes use the same diagnostic.
        }
        throw new IllegalArgumentException("--read-ahead-mib must be an integer from 1 to " + MAX_READ_AHEAD_MIB);
    }

    private static void replay(CsvInput input, PrintStream output, Settings settings, ReplayStats stats)
            throws IOException, InterruptedException {
        BigDecimal speed = settings.speed();
        if (settings.readAheadMiB() != 0) {
            replayWithReadAhead(input, output, speed, stats, settings.readAheadMiB() * BATCHES_PER_MIB);
            return;
        }
        long startedAt = 0;
        long target = 0;
        var batch = new OutputBatch(output, settings, stats);
        try {
            while (input.next()) {
                if (input.line == 2) {
                    if (!settings.discard()) {
                        writeBytes(output, CSV_HEADER, CSV_HEADER.length);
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
                    batch.add(input.row, input.rowStart, input.rowLength, input.line, startedAt, target);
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
            writeBytes(output, CSV_HEADER, CSV_HEADER.length);
        }
    }

    private static final class OutputBatch {
        private final PrintStream output;
        private final ReplayStats stats;
        private final boolean flushEach;
        private final byte[] pending;
        private int size;
        private long firstLine;
        private int rows;

        OutputBatch(PrintStream output, Settings settings, ReplayStats stats) {
            this.output = output;
            this.stats = stats;
            this.flushEach = settings.flushEach();
            int capacity = flushEach ? MAX_LINE_LENGTH + 1 : OUTPUT_BATCH_SIZE;
            this.pending = new byte[settings.discard() ? 0 : capacity];
        }

        void add(char[] row, int start, int length, long line, long playbackStarted, long target)
                throws IOException {
            if (size + length + 1 > pending.length) {
                flush(playbackStarted, target);
            }
            if (rows == 0) {
                firstLine = line;
            }
            // Validation already guarantees ASCII. Copy once and send bytes directly to stdout.
            size = copyAsciiLine(row, start, length, pending, size);
            rows++;
            if (flushEach) {
                flush(playbackStarted, target);
            }
        }

        void flush(long playbackStarted, long target) throws IOException {
            if (rows == 0) {
                return;
            }
            int bytes = size;
            int emitted = rows;
            // Clear before writing so a failed write is never retried on an unknown partial prefix.
            size = 0;
            rows = 0;
            emitBatch(output, stats, pending, bytes, firstLine, emitted, playbackStarted, target);
        }
    }

    private static void replayWithReadAhead(CsvInput input, PrintStream output, BigDecimal speed, ReplayStats stats,
                                            int batches)
            throws IOException, InterruptedException {
        var readAhead = new ReadAhead(input, batches);
        Thread reader = Thread.ofPlatform().daemon().name("tickreplay-reader").start(readAhead::run);
        try {
            long firstTimestamp = 0;
            long previousTimestamp = 0;
            long startedAt = 0;
            long target = 0;
            boolean headerWritten = false;
            for (Chunk chunk; (chunk = readAhead.ready.take()) != ReadAhead.END; ) {
                if (!headerWritten) {
                    writeBytes(output, CSV_HEADER, CSV_HEADER.length);
                    headerWritten = true;
                    firstTimestamp = chunk.timestamp;
                    previousTimestamp = chunk.timestamp;
                    startedAt = System.nanoTime();
                }
                if (chunk.timestamp != previousTimestamp) {
                    try {
                        target = offsetNanos(chunk.timestamp - firstTimestamp, speed);
                    } catch (ArithmeticException error) {
                        throw lineError(chunk.line, "replay delay is out of range at this speed");
                    }
                    waitUntil(startedAt, target);
                    previousTimestamp = chunk.timestamp;
                }
                emitBatch(output, stats, chunk.bytes, chunk.size, chunk.line, chunk.rows, startedAt, target);
                readAhead.free.add(chunk);
            }
            if (readAhead.failure != null) throw readAhead.failure;
            if (!headerWritten) writeBytes(output, CSV_HEADER, CSV_HEADER.length);
        } finally {
            reader.interrupt();
            reader.join();
        }
    }

    private static final class Chunk {
        private final byte[] bytes;
        private long timestamp;
        private long line;
        private int size;
        private int rows;

        Chunk(int capacity) {
            bytes = new byte[capacity];
        }
    }

    /** The reader owns a chunk until it queues it. The writer returns it only after flushing. */
    private static final class ReadAhead {
        private static final Chunk END = new Chunk(0);
        private final CsvInput input;
        private final ArrayBlockingQueue<Chunk> free;
        private final ArrayBlockingQueue<Chunk> ready;
        private IOException failure; // Published by adding END to ready.

        ReadAhead(CsvInput input, int batches) {
            this.input = input;
            this.free = new ArrayBlockingQueue<>(batches);
            this.ready = new ArrayBlockingQueue<>(batches + 1);
            for (int i = 0; i < batches; i++) free.add(new Chunk(OUTPUT_BATCH_SIZE));
        }

        void run() {
            try {
                fill();
            } catch (InterruptedException cancelled) {
                Thread.currentThread().interrupt();
            }
        }

        private void fill() throws InterruptedException {
            Chunk chunk = nextChunk();
            try {
                while (input.next()) {
                    if (chunk.rows != 0 && (chunk.timestamp != input.timestamp
                            || chunk.size + input.rowLength + 1 > chunk.bytes.length)) {
                        ready.add(chunk);
                        chunk = nextChunk();
                    }
                    if (chunk.rows == 0) {
                        chunk.timestamp = input.timestamp;
                        chunk.line = input.line;
                    }
                    chunk.size = copyAsciiLine(input.row, input.rowStart, input.rowLength, chunk.bytes, chunk.size);
                    chunk.rows++;
                }
            } catch (IOException error) {
                failure = error;
            } catch (RuntimeException error) {
                failure = new IOException("read-ahead failed", error);
            }
            if (chunk.rows != 0) ready.add(chunk);
            ready.add(END);
        }

        private Chunk nextChunk() throws InterruptedException {
            Chunk chunk = free.take();
            chunk.size = 0;
            chunk.rows = 0;
            return chunk;
        }
    }

    private static int copyAsciiLine(char[] row, int start, int length, byte[] bytes, int offset) {
        for (int i = 0; i < length; i++) bytes[offset + i] = (byte) row[start + i];
        bytes[offset + length] = '\n';
        return offset + length + 1;
    }

    private static void emitBatch(PrintStream output, ReplayStats stats, byte[] bytes, int size, long firstLine,
                                  int rows, long playbackStarted, long target) throws IOException {
        long writeStarted = stats == null ? 0 : System.nanoTime();
        writeBytes(output, bytes, size);
        if (stats != null) {
            stats.recordFlush(firstLine, rows, playbackStarted, target, writeStarted, System.nanoTime());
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
        private final char[] splitRow = new char[MAX_LINE_LENGTH];
        private final int[] commas = new int[3];
        private int position;
        private int limit;
        private boolean afterCarriageReturn;
        private long line = 1;
        private char[] row;
        private int rowStart;
        private int rowLength;
        private int commaCount;
        private long timestamp;
        private long firstTimestamp;
        private long previousTimestamp;

        CsvInput(Path path) throws IOException {
            reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
            try {
                int length = readLine(1);
                String header = length < 0 ? null : new String(row, rowStart, length);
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
            rowLength = readLine(line + 1);
            if (rowLength < 0) {
                return false;
            }
            line++;
            previousTimestamp = timestamp;
            if (commaCount != commas.length) {
                throw lineError(line, "expected four comma-separated fields");
            }
            timestamp = readTrade(row, rowStart, rowStart + rowLength, commas, line);
            if (line == 2) {
                firstTimestamp = timestamp;
                previousTimestamp = timestamp;
            } else if (timestamp < previousTimestamp) {
                throw lineError(line, "timestamp is earlier than the preceding trade");
            }
            return true;
        }

        /**
         * Sets the current row slice, which is valid until the next call. Rows within a reader
         * chunk stay in that chunk. Only a row crossing a read boundary uses the split buffer.
         */
        private int readLine(long number) throws IOException {
            int copied = 0;
            commaCount = 0;
            while (true) {
                if (position == limit) {
                    limit = reader.read(buffer);
                    position = 0;
                    if (limit < 0) {
                        limit = 0;
                        row = splitRow;
                        rowStart = 0;
                        return copied == 0 ? -1 : copied;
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
                while (position < limit) {
                    char next = buffer[position];
                    if (next == '\n' || next == '\r') break;
                    if (next == ',') {
                        if (commaCount < commas.length) commas[commaCount] = copied + position - start;
                        commaCount++;
                    }
                    position++;
                }
                int length = position - start;
                if (copied + length > MAX_LINE_LENGTH) {
                    throw lineError(number, "row exceeds " + MAX_LINE_LENGTH + " characters");
                }
                boolean terminated = position < limit;
                if (terminated) {
                    afterCarriageReturn = buffer[position++] == '\r';
                    if (copied == 0) {
                        row = buffer;
                        rowStart = start;
                        return length;
                    }
                }
                System.arraycopy(buffer, start, splitRow, copied, length);
                copied += length;
                if (terminated) {
                    row = splitRow;
                    rowStart = 0;
                    return copied;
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
                    "flush_mode":"%s","output_flushes":%d,"read_ahead_mib":%d,\
                    "lag_budget_ns":%s,"rows_over_budget":%s,"schedule_lag":%s,"output_write":%s}"""
                    .formatted(rows, speed, settings.discard(), System.nanoTime() - startedAt,
                            flushMode, writes.count, settings.readAheadMiB(),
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

    private static long readTrade(char[] row, int start, int end, int[] commas, long line) throws IOException {
        int symbolStart = start + commas[0] + 1;
        int priceStart = start + commas[1] + 1;
        int quantityStart = start + commas[2] + 1;
        long timestamp = readInteger(row, start, symbolStart - 1, line, "timestamp_ms");
        if (!validSymbol(row, symbolStart, priceStart - 1)) {
            throw lineError(line, "invalid symbol");
        }
        if (!positiveDecimal(row, priceStart, quantityStart - 1)) {
            throw lineError(line, "price must be a positive decimal");
        }
        if (readInteger(row, quantityStart, end, line, "quantity") == 0) {
            throw lineError(line, "quantity must be a positive integer");
        }
        return timestamp;
    }

    private static boolean validSymbol(char[] row, int start, int end) {
        int length = end - start;
        if (length < 1 || length > 64) {
            return false;
        }
        char first = row[start];
        if (first >= SYMBOL_KIND.length || SYMBOL_KIND[first] != SYMBOL_ALPHANUMERIC) return false;
        for (int index = start + 1; index < end; index++) {
            char symbol = row[index];
            if (symbol >= SYMBOL_KIND.length || SYMBOL_KIND[symbol] == 0) {
                return false;
            }
        }
        return true;
    }

    private static byte[] symbolKinds() {
        byte[] kinds = new byte[128];
        for (char c = '0'; c <= '9'; c++) kinds[c] = SYMBOL_ALPHANUMERIC;
        for (char c = 'A'; c <= 'Z'; c++) kinds[c] = SYMBOL_ALPHANUMERIC;
        for (char c = 'a'; c <= 'z'; c++) kinds[c] = SYMBOL_ALPHANUMERIC;
        for (char c : "._:/-".toCharArray()) kinds[c] = SYMBOL_PUNCTUATION;
        return kinds;
    }

    private static boolean positiveDecimal(char[] row, int start, int end) {
        boolean decimal = false;
        boolean positive = false;
        for (int index = start; index < end; index++) {
            char digit = row[index];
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

    private static long readInteger(char[] row, int start, int end, long line, String field) throws IOException {
        if (start == end) {
            throw lineError(line, field + " must be an unsigned decimal integer");
        }
        long value = 0;
        boolean overflow = false;
        boolean needsRangeCheck = end - start >= 19;
        for (int index = start; index < end; index++) {
            int digit = row[index] - '0';
            if (digit < 0 || digit > 9) {
                throw lineError(line, field + " must be an unsigned decimal integer");
            }
            if (needsRangeCheck && (value > Long.MAX_VALUE / 10
                    || (value == Long.MAX_VALUE / 10 && digit > Long.MAX_VALUE % 10))) {
                overflow = true;
            } else if (!overflow) {
                value = value * 10 + digit;
            }
        }
        if (overflow) {
            throw lineError(line, field + " exceeds the supported integer range");
        }
        return value;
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
        output.print(row + "\n");
        checkOutput(output);
    }

    private static void writeBytes(PrintStream output, byte[] bytes, int length) throws IOException {
        output.write(bytes, 0, length);
        checkOutput(output);
    }

    private static void checkOutput(PrintStream output) throws IOException {
        if (output.checkError()) {
            throw new IOException("could not write replay output");
        }
    }

    private static IOException lineError(long line, String message) {
        return new IOException("line " + line + ": " + message);
    }

    private record Settings(Path path, BigDecimal speed, boolean report, boolean discard, boolean flushEach,
                            long budgetNanos, int readAheadMiB) {
        boolean instrumented() {
            return report || budgetNanos >= 0;
        }
    }
}
