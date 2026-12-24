package dz4;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class FixedThreadPoolExecutor implements WorkStealing.ShutdownableExecutor {
    private final ExecutorService pool;

    public FixedThreadPoolExecutor(int size) {
        pool = Executors.newFixedThreadPool(size);
    }

    @Override
    public void execute(Runnable job) {
        pool.execute(job);
    }

    @Override
    public void shutdown() {
        pool.shutdown();
        // ждём завершения всех задач
        boolean interrupted = false;
        while (!pool.isTerminated()) {
            try {
                pool.awaitTermination(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }
}
