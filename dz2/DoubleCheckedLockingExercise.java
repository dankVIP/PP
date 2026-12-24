package dz2;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class DoubleCheckedLockingExercise {
    private static class ExpensiveResource {
        static final AtomicInteger constructions = new AtomicInteger();
        private int[] data;
        private long checksum;

        ExpensiveResource() {
            constructions.incrementAndGet();
            data = new int[10_000];
            for (int i = 0; i < data.length; i++) {
                data[i] = 31 * i + 17;
                checksum += data[i];
            }
        }

        boolean isValid() {
            if (data == null || data.length != 10_000) return false;
            long sum = 0;
            for (int i = 0; i < data.length; i++) {
                if (data[i] != 31 * i + 17) return false;
                sum += data[i];
            }
            return sum == checksum;
        }
    }

    private static class LazyResource {
        private final Object monitor = new Object();
        private volatile ExpensiveResource instance;

        ExpensiveResource getInstance() {
            ExpensiveResource current = instance;
            if (current != null) return current;

            synchronized (monitor) {
                if (instance == null) {
                    instance = new ExpensiveResource();
                }
                return instance;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(16);
        try {
            for (int round = 0; round < 100; round++) {
                LazyResource lazy = new LazyResource();
                int before = ExpensiveResource.constructions.get();
                CountDownLatch start = new CountDownLatch(1);
                List<Future<ExpensiveResource>> answers = new ArrayList<>();
                for (int i = 0; i < 32; i++) {
                    answers.add(pool.submit(() -> {
                        start.await();
                        ExpensiveResource resource = lazy.getInstance();
                        if (!resource.isValid()) throw new AssertionError("Ошибка инициализации");
                        return resource;
                    }));
                }
                start.countDown();
                ExpensiveResource first = answers.get(0).get(5, TimeUnit.SECONDS);
                for (var answer : answers) {
                    if (answer.get(5, TimeUnit.SECONDS) != first) throw new AssertionError();
                }
                if (ExpensiveResource.constructions.get() != before + 1) throw new AssertionError();
            }
            System.out.println("OK. В каждом из 100 раундов создан один объект на 32 обращения.");
        } finally {
            pool.shutdownNow();
        }
    }
}
