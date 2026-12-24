package dz1;

import java.util.concurrent.atomic.DoubleAdder;

public class Integral {
    public static final int SIZE = 10000000;
    public static final int THREADS = 6;
    public static final int ITEMS_PER_THREAD = SIZE / THREADS;

    public static double f(double x, int number) {
        if (number == 1) {
            return x * x;
        }
        return Math.exp(x) * Math.sin(x);
    }

    // суммируем значения функции
    public static double sum(int start, int finish, double a, double h, int number) {
        double count = 0;
        for (int i = start; i < finish; i++) {
            double x = a + (i + 0.5) * h;
            count += f(x, number);
        }
        return count;
    }

    public static Thread taskThread(int n, int[] schedule, double[] results,
                                    double a, double h, int number) {
        return new Thread(() -> {
            int start = schedule[n];
            int finish = schedule[n + 1];
            results[n] = sum(start, finish, a, h, number);
        });
    }

    public static double measureP(double a, double h, int number) throws InterruptedException {
        var threadsStart = new int[THREADS + 1];
        var threads = new Thread[THREADS];
        var results = new double[THREADS];

        // распределяем работу между потоками
        for (int i = 0; i < THREADS; i++) {
            threadsStart[i] = i * ITEMS_PER_THREAD;
        }
        // учитываем остаток в последнем потоке
        threadsStart[THREADS] = SIZE;

        for (int i = 0; i < THREADS; i++) {
            threads[i] = taskThread(i, threadsStart, results, a, h, number);
        }

        for (int i = 0; i < THREADS; i++) {
            threads[i].start();
        }

        // ждём завершения потоков
        for (int i = 0; i < THREADS; i++) {
            threads[i].join();
        }

        double pResult = 0;
        for (int i = 0; i < THREADS; i++) {
            pResult += results[i];
        }
        return pResult * h;
    }

    static class Counter {
        double value;
        synchronized void add(double x) {
            value += x;
        }
    }

    static double shared(double a, double h, int number, boolean atomic) throws InterruptedException {
        Thread[] threads = new Thread[THREADS];
        DoubleAdder adder = new DoubleAdder();
        Counter counter = new Counter();
        for (int i = 0; i < THREADS; i++) {
            int from = i * ITEMS_PER_THREAD;
            int to = i == THREADS - 1 ? SIZE : from + ITEMS_PER_THREAD;
            threads[i] = new Thread(() -> {
                for (int j = from; j < to; j++) {
                    double y = f(a + (j + 0.5) * h, number);
                    if (atomic) adder.add(y);
                    else counter.add(y);
                }
            });
            threads[i].start();
        }
        for (Thread t : threads) t.join();
        return h * (atomic ? adder.sum() : counter.value);
    }

    public static void main(String[] args) throws InterruptedException {
        double a = 0;
        double b = 1;
        double h = (b - a) / SIZE;

        System.out.printf("Отрезок [%s, %s], разбиений: %d, потоков: %d%n", a, b, SIZE, THREADS);

        for (int number = 1; number <= 2; number++) {
            if (number == 1) {
                System.out.println("\nf(x) = x^2");
            } else {
                System.out.println("\nf(x) = e^x * sin(x)");
            }

            // прогрев
            sum(0, SIZE, a, h, number);
            measureP(a, h, number);

            // последовательный расчёт
            long start = System.nanoTime();
            double result = sum(0, SIZE, a, h, number) * h;
            double time = (System.nanoTime() - start) / 1000000.0;

            // параллельный расчёт
            long pStart = System.nanoTime();
            double pResult = measureP(a, h, number);
            double pTime = (System.nanoTime() - pStart) / 1000000.0;

            System.out.printf("Последовательно: %.12f, %.3f мс%n", result, time);
            System.out.printf("Параллельно:     %.12f, %.3f мс%n", pResult, pTime);
            System.out.printf("Ускорение: %.2f раза%n", time / pTime);
            if (Math.abs(result - pResult) > 1e-9) throw new AssertionError();
            for (boolean atomic : new boolean[]{true, false}) {
                long t = System.nanoTime();
                double value = shared(a, h, number, atomic);
                double ms = (System.nanoTime() - t) / 1e6;
                if (Math.abs(result - value) > 1e-9) throw new AssertionError();
                System.out.printf("%s: %.12f, %.3f мс%n",
                        atomic ? "DoubleAdder" : "Монитор", value, ms);
            }
        }
    }
}
