package dz1;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

public class Summa {
    static final int SIZE = 10_000_000;
    static final int THREADS = 6;

    static class Counter {
        int value;
        synchronized void add(int x) {
            value += x;
        }
    }

    enum Mode { LOCAL, MONITOR, ATOMIC }

    static int parallel(int[] a, Mode mode) throws InterruptedException {
        Thread[] threads = new Thread[THREADS];
        int[] parts = new int[THREADS];
        Counter counter = new Counter();
        AtomicInteger atomic = new AtomicInteger();

        for (int i = 0; i < THREADS; i++) {
            int id = i;
            // делим массив на равные части
            int from = (int) ((long) i * a.length / THREADS);
            int to = (int) ((long) (i + 1) * a.length / THREADS);
            threads[i] = new Thread(() -> {
                int sum = 0;
                for (int j = from; j < to; j++) {
                    switch (mode) {
                        case LOCAL -> sum += a[j];
                        case MONITOR -> counter.add(a[j]);
                        case ATOMIC -> atomic.addAndGet(a[j]);
                    }
                }
                parts[id] = sum;
            });
            threads[i].start();
        }
        for (Thread t : threads) t.join();
        return switch (mode) {
            case LOCAL -> Arrays.stream(parts).sum();
            case MONITOR -> counter.value;
            case ATOMIC -> atomic.get();
        };
    }

    public static void main(String[] args) throws InterruptedException {
        int[] values = new Random(42).ints(SIZE, -99, 100).toArray();
        long start = System.nanoTime();
        int expected = 0;
        for (int x : values) expected += x;
        System.out.printf("Последовательно %d, %.3f мс%n", expected, (System.nanoTime() - start) / 1e6);
        for (Mode mode : Mode.values()) {
            start = System.nanoTime();
            int result = parallel(values, mode);
            double ms = (System.nanoTime() - start) / 1e6;
            if (result != expected) throw new AssertionError(mode);
            System.out.printf("%s %d, %.3f мс%n", mode, result, ms);
        }
    }
}
