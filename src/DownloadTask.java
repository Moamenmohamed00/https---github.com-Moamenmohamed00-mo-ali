import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.function.Consumer;

public class DownloadTask implements Callable<Long> {

    private final String sourceFile;
    private final Chunk chunk;
    private final FileAssembler assembler;
    private final Consumer<Long> progressCallback; // bytes read callback
    private final Consumer<String> logCallback;    // textual log callback

    private static final int BUFFER = 4096; // 4KB buffer to simulate streaming

    public DownloadTask(
            String sourceFile,
            Chunk chunk,
            FileAssembler assembler,
            Consumer<Long> progressCallback,
            Consumer<String> logCallback
    ) {
        this.sourceFile = sourceFile;
        this.chunk = chunk;
        this.assembler = assembler;
        this.progressCallback = progressCallback;
        this.logCallback = logCallback;
    }

    @Override
    public Long call() throws Exception {
        String threadName = Thread.currentThread().getName();
        logCallback.accept(threadName + " START chunk [" + chunk.start + " - " + chunk.end + "]");

        RandomAccessFile input = null;
        long position = chunk.start;
        long remaining = chunk.end - chunk.start;
        long totalRead = 0;

        try {
            input = new RandomAccessFile(sourceFile, "r");
            input.seek(position);

            byte[] buffer = new byte[BUFFER];

            while (remaining > 0) {

                if (Thread.currentThread().isInterrupted()) {
                    logCallback.accept(threadName + " INTERRUPTED chunk at pos " + position);
                    throw new InterruptedException("Task interrupted");
                }

                int toRead = (int) Math.min(buffer.length, remaining);
                int read = input.read(buffer, 0, toRead);
                if (read == -1) break;

                // prepare data slice of actual bytes read
                byte[] slice = (read == buffer.length) ? buffer : Arrays.copyOf(buffer, read);

                // write to final file at the correct absolute position
                assembler.write(position, slice);

                // update counters
                position += read;
                remaining -= read;
                totalRead += read;

                // report incremental progress
                progressCallback.accept((long) read);

                // small sleep to simulate network/IO and allow visible progress
                try {
                    Thread.sleep(50); // tune this to make the GUI progress visible
                } catch (InterruptedException ie) {
                    // preserve interruption status and bubble up
                    Thread.currentThread().interrupt();
                    throw ie;
                }
            }

            logCallback.accept(threadName + " FINISHED chunk [" + chunk.start + " - " + chunk.end + "]");
            return totalRead;

        } finally {
            if (input != null) try { input.close(); } catch (Exception ignored) {}
        }
    }
}
