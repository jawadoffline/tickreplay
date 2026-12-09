import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

public final class ReplayLoadTest {
    public static void main(String[] args) throws Exception {
        int count = args.length == 0 ? 1_000_000 : Integer.parseInt(args[0]);
        if (count <= 0) {
            throw new IllegalArgumentException("expected a positive row count");
        }
        var recording = Files.createTempFile("tickreplay-load-", ".csv");
        try {
            try (var writer = Files.newBufferedWriter(recording)) {
                writer.write("timestamp_ms,symbol,price,quantity\n");
                for (int row = 0; row < count; row++) {
                    writer.write((1760000000000L + row / 10) + ",DEMO-A,123.45000,25\n");
                }
            }
            var profile = new ByteArrayOutputStream();
            var report = new ByteArrayOutputStream();
            var output = new CountingSink();
            try (var profileOut = new PrintStream(profile);
                 var csvOut = new PrintStream(output);
                 var errors = new PrintStream(report)) {
                int inspected = TickReplay.run(new String[]{"inspect", recording.toString()}, profileOut, errors);
                int replayed = TickReplay.run(new String[]{"--speed", "max", "--report", recording.toString()},
                        csvOut, errors);
                String rowCount = "\"rows\":" + count + ",";
                if (inspected != 0 || replayed != 0 || output.lines != (long) count + 1
                        || !profile.toString(StandardCharsets.UTF_8).contains(rowCount)
                        || !report.toString(StandardCharsets.UTF_8).contains(rowCount)) {
                    throw new AssertionError("incomplete scan or replay: " + report.toString(StandardCharsets.UTF_8));
                }
            }
            System.out.printf("Inspected and replayed %,d rows (%,d bytes) with a %,d MiB maximum Java heap.%n",
                    count, Files.size(recording), Runtime.getRuntime().maxMemory() / 1_048_576);
        } finally {
            Files.delete(recording);
        }
    }

    private static final class CountingSink extends OutputStream {
        long lines;

        @Override
        public void write(int value) {
            if (value == '\n') {
                lines++;
            }
        }

        @Override
        public void write(byte[] bytes, int start, int length) {
            for (int index = start; index < start + length; index++) {
                write(bytes[index]);
            }
        }
    }
}
