import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.concurrent.atomic.AtomicBoolean;

public class DownloadManager {

    private ExecutorService pool;
    private final int threads;
    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final List<Future<Long>> futures = new ArrayList<>();

    public DownloadManager(int threads) {
        this.threads = threads;
    }

    private void ensurePool() {
        if (pool == null || pool.isShutdown()) {
            pool = Executors.newFixedThreadPool(threads);
        }
    }

    /**
     * Parallel download returning elapsed time in ms.
     */
    public long downloadParallel(
            String source,
            String target,
            Consumer<Long> progress,
            Consumer<String> log
    ) throws Exception {

        ensurePool();
        cancelled.set(false);
        futures.clear();

        File file = new File(source);
        long fileSize = file.length();
        int chunkSize = 1024 * 100; // 100KB

        FileAssembler assembler = new FileAssembler(target);

        long startTime = System.currentTimeMillis();

        long start = 0;
        while (start < fileSize) {
            long end = Math.min(start + chunkSize, fileSize);
            Chunk chunk = new Chunk(start, end);

            Future<Long> f = pool.submit(new DownloadTask(source, chunk, assembler, bytes -> {
                // progress callback from task
                if (!cancelled.get()) progress.accept(bytes);
            }, msg -> {
                if (!cancelled.get()) log.accept(msg);
            }));

            futures.add(f);
            start = end;
        }

        // wait for completion or cancellation
        try {
            for (Future<Long> f : futures) {
                if (cancelled.get()) {
                    // try to cancel running tasks
                    f.cancel(true);
                } else {
                    try {
                        f.get(); // wait for task
                    } catch (CancellationException ce) {
                        // task was cancelled
                    }
                }
            }
        } finally {
            // always close assembler
            assembler.close();
        }

        return System.currentTimeMillis() - startTime;
    }

    /**
     * Sequential copy (streaming) returning elapsed time in ms.
     */
    public long downloadSequential(
            String source,
            String target,
            Consumer<Long> progress,
            Consumer<String> log
    ) throws Exception {

        cancelled.set(false);
        File inputFile = new File(source);
        long fileSize = inputFile.length();

        RandomAccessFile in = new RandomAccessFile(source, "r");
        RandomAccessFile out = new RandomAccessFile(target, "rw");

        long startTime = System.currentTimeMillis();

        byte[] buffer = new byte[4096];
        long total = 0;
        int read;

        try {
            while ((read = in.read(buffer)) != -1) {
                if (cancelled.get()) {
                    log.accept("Sequential: cancelled");
                    break;
                }
                out.write(buffer, 0, read);
                total += read;
                progress.accept((long) read);
                log.accept("Sequential wrote total " + total + " bytes");
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw ie;
                }
            }
        } finally {
            in.close();
            out.close();
        }

        return System.currentTimeMillis() - startTime;
    }

    /**
     * Cancel all running tasks (attempt interruption).
     */
    public void cancelAll() {
        cancelled.set(true);
        if (pool != null) {
            // try to cancel all futures
            for (Future<Long> f : futures) {
                f.cancel(true);
            }
            pool.shutdownNow();
        }
    }

    public void shutdown() {
        if (pool != null) {
            pool.shutdown();
        }
    }
}
