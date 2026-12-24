package dz6;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

public class MutexWorkshop {
    interface Mutex {
        void lock();
        void unlock();
    }

    static class SpinMutex implements Mutex {
        protected final AtomicReference<Thread> owner = new AtomicReference<>();

        protected void checkEntry(Thread t) {
            if (owner.get() == t) throw new IllegalStateException("Повторный вход");
        }

        public void lock() {
            Thread t = Thread.currentThread();
            checkEntry(t);
            while (!owner.compareAndSet(null, t)) Thread.onSpinWait();
        }

        public void unlock() {
            if (!owner.compareAndSet(Thread.currentThread(), null))
                throw new IllegalMonitorStateException();
        }
    }

    static final class ReentrantSpinMutex extends SpinMutex {
        private int depth;

        @Override
        public void lock() {
            if (owner.get() == Thread.currentThread()) {
                depth = Math.incrementExact(depth);
            } else {
                super.lock();
                depth = 1;
            }
        }

        @Override
        public void unlock() {
            if (owner.get() != Thread.currentThread()) throw new IllegalMonitorStateException();
            if (--depth == 0) super.unlock();
        }
    }

    // версия для двух участников
    // повторяем попытку после регистрации ожидающего
    static final class OneWaiterMutex extends SpinMutex {
        private final AtomicReference<Thread> waiter = new AtomicReference<>();

        @Override
        public void lock() {
            Thread t = Thread.currentThread();
            checkEntry(t);
            if (owner.compareAndSet(null, t)) return;
            // второй поток мог уже получить замок
            // но ещё не очистить waiter
            // его cas не затронет нашу запись
            waiter.set(t);
            boolean interrupted = false;
            while (!owner.compareAndSet(null, t)) {
                LockSupport.park(this);
                if (Thread.interrupted()) interrupted = true;
            }
            waiter.compareAndSet(t, null);
            if (interrupted) t.interrupt();
        }

        @Override
        public void unlock() {
            super.unlock();
            LockSupport.unpark(waiter.get());
        }
    }

    static final class QueuedMutex extends SpinMutex {
        private final ConcurrentLinkedQueue<Thread> queue = new ConcurrentLinkedQueue<>();

        @Override
        public void lock() {
            Thread t = Thread.currentThread();
            checkEntry(t);
            queue.add(t);
            boolean interrupted = false;
            while (queue.peek() != t || !owner.compareAndSet(null, t)) {
                LockSupport.park(this);
                if (Thread.interrupted()) interrupted = true;
            }
            queue.remove();
            if (interrupted) t.interrupt();
        }

        @Override
        public void unlock() {
            super.unlock();
            LockSupport.unpark(queue.peek());
        }
    }

    // тестовая обвязка
    private static final long TIMEOUT_MS = 10_000;
    private static final class Counter { long value; }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static Thread launch(String name, AtomicReference<Throwable> failure,
                                 Runnable action) {
        Thread t = new Thread(() -> {
            try { action.run(); }
            catch (Throwable e) { failure.compareAndSet(null, e); }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }

    private static void joinAll(List<Thread> threads, AtomicReference<Throwable> failure)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        for (Thread t : threads) {
            while (t.isAlive() && failure.get() == null) {
                long left = deadline - System.nanoTime();
                if (left <= 0) throw new AssertionError("Таймаут: проверьте протокол ожидания");
                t.join(Math.min(100, Math.max(1, TimeUnit.NANOSECONDS.toMillis(left))));
            }
            if (failure.get() != null) throw new AssertionError("Ошибка в рабочем потоке", failure.get());
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(TIMEOUT_MS, TimeUnit.MILLISECONDS))
                throw new AssertionError("Таймаут сигнала");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Обвязка прервана", e);
        }
    }

    private static void counterTest(Mutex mutex, int threadCount) throws Exception {
        Counter counter = new Counter();
        AtomicInteger inside = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        int iterations = 10_000;
        for (int i = 0; i < threadCount; i++) {
            threads.add(launch("counter-" + i, failure, () -> {
                await(start);
                for (int j = 0; j < iterations; j++) {
                    mutex.lock();
                    try {
                        int count = inside.incrementAndGet();
                        try {
                            require(count == 1, "Одновременно вошли несколько потоков");
                            long old = counter.value;
                            if ((j & 255) == 0) Thread.yield();
                            counter.value = old + 1;
                        } finally { inside.decrementAndGet(); }
                    } finally { mutex.unlock(); }
                }
            }));
        }
        start.countDown();
        joinAll(threads, failure);
        require(counter.value == (long) threadCount * iterations, "Потеря обновлений");
        System.out.println("OK: счётчик=" + counter.value + ", потоков=" + threadCount);
    }

    private static void ownerTest(Mutex mutex) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        mutex.lock();
        try {
            Thread stranger = launch("stranger", failure, () -> {
                boolean rejected = false;
                try { mutex.unlock(); }
                catch (IllegalMonitorStateException expected) { rejected = true; }
                require(rejected, "Чужой unlock должен быть отклонён");
            });
            joinAll(List.of(stranger), failure);
        } finally { mutex.unlock(); }
        boolean rejected = false;
        try { mutex.unlock(); }
        catch (IllegalMonitorStateException expected) { rejected = true; }
        require(rejected, "Повторный unlock свободного замка должен быть отклонён");
        System.out.println("OK: проверка владельца");
    }

    private static void nestedTest(Mutex mutex) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread t = launch("nested", failure, () -> {
            mutex.lock();
            try {
                mutex.lock();
                try { /* вложенная секция */ }
                finally { mutex.unlock(); }
            } finally { mutex.unlock(); }
        });
        joinAll(List.of(t), failure);
        System.out.println("OK: вложенный захват и полное освобождение");
        counterTest(mutex, 2);
    }

    private static void partialReleaseTest(Mutex mutex) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch attempting = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        mutex.lock();
        Thread competitor;
        try {
            mutex.lock();
            try {
                competitor = launch("partial-release", failure, () -> {
                    attempting.countDown();
                    mutex.lock();
                    try { entered.countDown(); }
                    finally { mutex.unlock(); }
                });
                await(attempting);
            } finally { mutex.unlock(); }
            require(!entered.await(50, TimeUnit.MILLISECONDS),
                    "Промежуточный unlock освободил реентерабельный замок");
        } finally { mutex.unlock(); }
        joinAll(List.of(competitor), failure);
        require(entered.getCount() == 0, "Последний unlock не освободил замок");
        System.out.println("OK: промежуточный unlock сохраняет владение");
    }

    private static void nonReentrantTest(Mutex mutex) {
        mutex.lock();
        try {
            boolean rejected = false;
            try { mutex.lock(); }
            catch (IllegalStateException expected) { rejected = true; }
            require(rejected, "Повторный вход должен быть явно отклонён");
        } finally { mutex.unlock(); }
        System.out.println("OK: повторный вход отклонён");
    }

    private static void interruptTest(Mutex mutex) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch attempting = new CountDownLatch(1);
        CountDownLatch acquired = new CountDownLatch(1);
        mutex.lock();
        Thread waiter;
        try {
            waiter = launch("interrupted-waiter", failure, () -> {
                attempting.countDown();
                mutex.lock();
                try {
                    require(Thread.currentThread().isInterrupted(), "Статус interrupt потерян");
                    acquired.countDown();
                } finally { mutex.unlock(); }
            });
            await(attempting);
            waiter.interrupt();
            require(!acquired.await(50, TimeUnit.MILLISECONDS), "Вход при занятом замке");
        } finally { mutex.unlock(); }
        joinAll(List.of(waiter), failure);
        require(acquired.getCount() == 0, "Ожидающий не получил замок");
        System.out.println("OK: interrupt не отменил ожидание, статус сохранён");
    }

    private record WaitingResult(String mode, long wallNanos, long cpuNanos) {}

    private static WaitingResult waitingSample(boolean spin, long millis) throws Exception {
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        boolean cpuAvailable = bean.isCurrentThreadCpuTimeSupported();
        if (cpuAvailable && !bean.isThreadCpuTimeEnabled()) {
            try { bean.setThreadCpuTimeEnabled(true); }
            catch (UnsupportedOperationException | SecurityException e) { cpuAvailable = false; }
        }
        final boolean measureCpu = cpuAvailable && bean.isThreadCpuTimeEnabled();
        AtomicBoolean released = new AtomicBoolean();
        AtomicReference<WaitingResult> result = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch ready = new CountDownLatch(1);
        Thread waiter = launch("demo-" + (spin ? "spin" : "park"), failure, () -> {
            long cpuStart = measureCpu ? bean.getCurrentThreadCpuTime() : -1;
            long start = System.nanoTime();
            ready.countDown();
            while (!released.get()) {
                if (spin) Thread.onSpinWait();
                else LockSupport.park(released);
            }
            long wall = System.nanoTime() - start;
            long cpuEnd = measureCpu ? bean.getCurrentThreadCpuTime() : -1;
            result.set(new WaitingResult(spin ? "spin" : "park", wall,
                    cpuStart >= 0 && cpuEnd >= 0 ? cpuEnd - cpuStart : -1));
        });
        await(ready);
        try { Thread.sleep(millis); }
        finally {
            released.set(true);
            LockSupport.unpark(waiter);
        }
        joinAll(List.of(waiter), failure);
        return result.get();
    }

    private static void waitingDemo(long millis) throws Exception {
        require(millis >= 50 && millis <= 3000, "Длительность: от 50 до 3000 ms");
        System.out.println("Один ожидающий поток; разрешение продолжить через " + millis + " ms.");
        for (int round = 0; round < 2; round++) {
            for (boolean spin : new boolean[] {true, false}) {
                WaitingResult r = waitingSample(spin, millis);
                String cpu = r.cpuNanos < 0 ? "недоступно" : String.format("%.2f ms", r.cpuNanos / 1e6);
                System.out.printf("%s: wall=%.2f ms, CPU=%s%n", r.mode, r.wallNanos / 1e6, cpu);
            }
        }
        System.out.println("Сравните расход CPU, не небольшие различия wall time.");
    }

    private static void runStep(String step) throws Exception {
        switch (step) {
            case "spin" -> {
                Mutex m = new SpinMutex();
                ownerTest(m); nonReentrantTest(m); counterTest(m, 4);
            }
            case "reentrant" -> {
                Mutex m = new ReentrantSpinMutex();
                ownerTest(m); nestedTest(m); partialReleaseTest(m); counterTest(m, 4);
            }
            case "parked" -> {
                Mutex m = new OneWaiterMutex();
                ownerTest(m); nonReentrantTest(m); counterTest(m, 2); interruptTest(m);
            }
            case "queue" -> {
                Mutex m = new QueuedMutex();
                ownerTest(m); nonReentrantTest(m); counterTest(m, 6); interruptTest(m);
            }
            default -> throw new IllegalArgumentException("Неизвестный шаг: " + step);
        }
    }

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "all" : args[0];
        if (command.equals("help")) {
            System.out.println("Команды для проверки мьютексов");
            System.out.println("java MutexWorkshop.java demo [50..3000 ms]");
            System.out.println("java MutexWorkshop.java spin|reentrant|parked|queue|all");
            return;
        }
        if (command.equals("demo")) {
            waitingDemo(args.length > 1 ? Long.parseLong(args[1]) : 500);
            return;
        }
        // заранее загружаем класс парковки
        LockSupport.unpark(null);
        if (command.equals("all")) {
            for (String step : new String[] {"spin", "reentrant", "parked", "queue"}) {
                System.out.println("=== " + step + " ===");
                runStep(step);
            }
        } else runStep(command);
    }
}
