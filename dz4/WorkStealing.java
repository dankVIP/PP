package dz4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.List;
import java.util.Random;
import java.util.Vector;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

public class WorkStealing {

    interface Shutdownable {
        void shutdown();
    }

    public interface ShutdownableExecutor extends Shutdownable, Executor {}

    // исполнители для сравнения
    static class ThreadPerTaskExecutor implements ShutdownableExecutor {
        List<Thread> threads = new ArrayList<>();

        @Override
        public void execute(Runnable command) {
            var t = new Thread(command);
            threads.add(t);
            t.start();
        }

        public void shutdown() {
            threads.forEach(t -> {
                try {
                    t.join();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    static class RoundRobinExecutor implements ShutdownableExecutor {

        protected static final Runnable EXIT_TASK = () -> {};

        AtomicInteger counter = new AtomicInteger(0);

        List<Thread> threads;
        Vector<BlockingDeque<Runnable>> tasks;
        volatile boolean isShuttingDown = false;

        RoundRobinExecutor(int threads) {
            Supplier<IntStream> stream = () -> IntStream.iterate(0, x -> x < threads, x -> x + 1);
            tasks = new Vector<>(
                    stream.get()
                            .mapToObj(x -> new LinkedBlockingDeque<Runnable>())
                            .toList());
            this.threads = stream.get()
                    .mapToObj(this::spawnThread)
                    .toList();
            this.threads.forEach(Thread::start);
        }

        Thread spawnThread(int id) {
            return new Thread(() -> {
                while (true) {
                    Runnable task;
                    try {
                        task = tasks.get(id).takeFirst();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (task == EXIT_TASK)
                        return;
                    task.run();
                }
            });
        }

        @Override
        public void shutdown() {
            synchronized (this) {
                if (!isShuttingDown) {
                    isShuttingDown = true;
                    tasks.forEach(queue -> queue.addLast(EXIT_TASK));
                }
            }
            threads.forEach(t -> {
                try {
                    t.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });
        }

        @Override
        public synchronized void execute(Runnable command) {
            if (isShuttingDown)
                throw new RejectedExecutionException("Executor is shutting down");
            tasks.get(counter.addAndGet(1) % threads.size()).addLast(command);
        }
    }

    static class WorkStealingExecutor extends RoundRobinExecutor {

        WorkStealingExecutor(int threads) {
            super(threads);
        }

        @Override
        Thread spawnThread(int id) {
            return new Thread(() -> {
                while (true) {
                    Runnable task = tasks.get(id).pollFirst();
                    if (task == null)
                        task = stealTask(id);

                    if (task == null) {
                        try {
                            task = tasks.get(id).pollFirst(1, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        if (task == null)
                            continue;
                    }

                    if (task == EXIT_TASK) {
                        task = stealTask(id);
                        if (task == null)
                            return;
                        tasks.get(id).addLast(EXIT_TASK);
                    }

                    task.run();
                }
            });
        }

        private Runnable stealTask(int thiefId) {
            for (int offset = 1; offset < tasks.size(); offset++) {
                var queue = tasks.get((thiefId + offset) % tasks.size());
                var task = queue.pollLast();

                if (task == EXIT_TASK) {
                    task = queue.pollLast();
                    queue.addLast(EXIT_TASK);
                }

                if (task != null)
                    return task;
            }
            return null;
        }
    }

    static final int THREADS = 10;
    static final int TASKS = 200;
    static final int MEAN = 5;
    enum Distribution { UNIFORM, PERIODIC, PARETO }

    // вычисления с одинаковым числом операций
    public static long blackHole(long difficulty) {
        long x = 1234567;
        for (long i = 0; i < difficulty; i++) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
        }
        return x;
    }

    static int[] durations(Distribution kind) {
        Random random = new Random(42);
        int[] a = new int[TASKS];
        for (int i = 0; i < TASKS; i++) {
            a[i] = switch (kind) {
                case UNIFORM -> random.nextInt(2 * MEAN + 1);
                case PERIODIC -> i % THREADS == 0 ? THREADS * MEAN : 0;
                case PARETO -> (int) Math.round(Math.min(100 * MEAN,
                        MEAN / 3.0 / Math.pow(1 - random.nextDouble(), 2.0 / 3)));
            };
        }
        // выравниваем общую нагрузку
        long total = Arrays.stream(a).sum();
        long sum = 0;
        int previous = 0;
        for (int i = 0; i < a.length; i++) {
            sum += a[i];
            int end = (int) (sum * TASKS * MEAN / total);
            a[i] = end - previous;
            previous = end;
        }
        return a;
    }

    enum Kind { ThreadPerTask, RoundRobin, WorkStealing, FixedThreadPool }

    static ShutdownableExecutor create(Kind kind) {
        return switch (kind) {
            case ThreadPerTask -> new ThreadPerTaskExecutor();
            case RoundRobin -> new RoundRobinExecutor(THREADS);
            case WorkStealing -> new WorkStealingExecutor(THREADS);
            case FixedThreadPool -> new FixedThreadPoolExecutor(THREADS);
        };
    }

    static double measure(Kind kind, int[] times, boolean cpu) {
        long[] results = new long[times.length];
        AtomicReference<Throwable> error = new AtomicReference<>();
        long start = System.nanoTime();
        ShutdownableExecutor executor = create(kind);
        try {
            for (int i = 0; i < times.length; i++) {
                int id = i;
                executor.execute(() -> {
                    if (cpu) {
                        results[id] = blackHole(times[id] * 200_000L);
                    } else {
                        try {
                            Thread.sleep(times[id]);
                            results[id] = 1;
                        } catch (InterruptedException e) {
                            error.compareAndSet(null, e);
                            Thread.currentThread().interrupt();
                        }
                    }
                });
            }
        } finally {
            executor.shutdown();
        }
        double ms = (System.nanoTime() - start) / 1e6;
        if (error.get() != null) throw new AssertionError(error.get());
        for (long result : results) {
            if (result == 0) throw new AssertionError("Пропущена задача");
        }
        if (cpu) checksum = Arrays.hashCode(results);
        return ms;
    }

    static volatile int checksum;

    public static void main(String[] args) {
        System.out.println("Время в мс. Потоков в пуле: " + THREADS + ", задач: " + TASKS);
        for (boolean cpu : new boolean[]{false, true}) {
            System.out.printf("%-12s %10s %10s %10s %10s%n", cpu ? "blackHole" : "sleep",
                    "PerTask", "RoundRobin", "Stealing", "FixedPool");
            for (Distribution d : Distribution.values()) {
                int[] times = durations(d);
                System.out.printf("%-12s", d);
                Integer expected = null;
                for (Kind kind : Kind.values()) {
                    measure(kind, times, cpu);
                    double[] runs = new double[3];
                    for (int i = 0; i < runs.length; i++) {
                        runs[i] = measure(kind, times, cpu);
                        if (cpu) {
                            if (expected != null && checksum != expected) throw new AssertionError();
                            expected = checksum;
                        }
                    }
                    Arrays.sort(runs);
                    System.out.printf(" %10.2f", runs[1]);
                }
                System.out.println();
            }
        }
    }
}