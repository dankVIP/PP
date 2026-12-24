package dz6;

import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import java.util.Objects;

public class BoundedQueueWorkshop {
    static final class TryQueue<E> {
        private final ArrayDeque<E> buffer = new ArrayDeque<>();
        private final ReentrantLock mutex = new ReentrantLock();
        private final int capacity;

        TryQueue(int capacity) {
            if (capacity < 1) throw new IllegalArgumentException();
            this.capacity = capacity;
        }

        boolean offer(E value) {
            Objects.requireNonNull(value);
            mutex.lock();
            try {
                if (buffer.size() == capacity) return false;
                buffer.addLast(value);
                return true;
            } finally {
                mutex.unlock();
            }
        }

        E poll() {
            mutex.lock();
            try {
                return buffer.isEmpty() ? null : buffer.removeFirst();
            } finally {
                mutex.unlock();
            }
        }
    }

    static final class BlockingQueue<E> {
        private final ArrayDeque<E> buffer = new ArrayDeque<>();
        private final ReentrantLock mutex = new ReentrantLock();
        private final Semaphore slots;
        private final int capacity;
        private final Semaphore items = new Semaphore(0);

        BlockingQueue(int capacity) {
            if (capacity < 1) throw new IllegalArgumentException();
            this.capacity = capacity;
            slots = new Semaphore(capacity);
        }

        void put(E value) throws InterruptedException {
            Objects.requireNonNull(value);
            slots.acquire();
            try {
                mutex.lockInterruptibly();
                try {
                    buffer.addLast(value);
                } finally {
                    mutex.unlock();
                }
            } catch (InterruptedException | RuntimeException | Error e) {
                slots.release();
                throw e;
            }
            items.release();
        }

        E take() throws InterruptedException {
            items.acquire();
            E result;
            try {
                mutex.lockInterruptibly();
                try {
                    result = buffer.removeFirst();
                } finally {
                    mutex.unlock();
                }
            } catch (InterruptedException | RuntimeException | Error e) {
                items.release();
                throw e;
            }
            slots.release();
            return result;
        }
    }

    record Job(int id) { boolean isStop() { return id == -1; } }

    // тестовая обвязка
    private static final long DEADLINE_SECONDS = 15;
    @FunctionalInterface interface Action { void run() throws Exception; }

    static final class Group {
        final AtomicReference<Throwable> failure;
        Group() { this(new AtomicReference<>()); }
        Group(AtomicReference<Throwable> failure) { this.failure = failure; }
        final List<Thread> threads = new ArrayList<>();
        Thread start(String name, Action action) {
            Thread t = new Thread(() -> {
                try { action.run(); }
                catch (Throwable e) { failure.compareAndSet(null, e); }
            }, name);
            t.setDaemon(true);
            threads.add(t);
            t.start();
            return t;
        }
        void join() throws Exception { join(DEADLINE_SECONDS); }
        void join(long seconds) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            for (Thread t : threads) {
                while (t.isAlive()) {
                    checkFailure();
                    if (System.nanoTime() >= deadline) throw new AssertionError("Таймаут: " + t.getName());
                    t.join(20);
                }
            }
            checkFailure();
        }
        void checkFailure() {
            if (failure.get() != null) throw new AssertionError("Ошибка рабочего потока", failure.get());
        }
    }
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
    private static void await(CountDownLatch latch) throws InterruptedException {
        require(latch.await(DEADLINE_SECONDS, TimeUnit.SECONDS), "Таймаут сигнала");
    }
    // проверяем поля очереди в состоянии покоя
    private static void idle(BlockingQueue<?> q, int size) {
        require(q.buffer.size() == size, "Неверный размер");
        require(q.items.availablePermits() == size, "Потеря/избыток разрешений items");
        require(q.slots.availablePermits() == q.capacity - size, "Потеря/избыток slots");
    }

    private static void dequeTest() {
        ArrayDeque<Integer> deque = new ArrayDeque<>();
        for (int i = 0; i < 100; i++) {
            deque.addLast(i); deque.addLast(i + 1);
            require(deque.removeFirst() == i && deque.removeFirst() == i + 1, "FIFO деки");
            require(deque.isEmpty(), "Дека должна быть пуста");
        }
        System.out.println("OK: готовая ArrayDeque, добавление в конец и извлечение из начала");
    }
    private static void tryTest() throws Exception {
        TryQueue<Integer> q = new TryQueue<>(2);
        require(q.poll() == null, "Пустая очередь");
        require(q.offer(1) && q.offer(2) && !q.offer(3), "Переполнение");
        require(q.poll() == 1 && q.offer(3) && q.poll() == 2 && q.poll() == 3, "FIFO");
        require(q.poll() == null, "Очередь должна быть пуста");
        boolean rejected = false;
        try { q.offer(null); } catch (NullPointerException expected) { rejected = true; }
        require(rejected, "null запрещён в TryQueue");
        TryQueue<Integer> concurrent = new TryQueue<>(3);
        AtomicIntegerArray seen = new AtomicIntegerArray(4000);
        Group group = new Group();
        for (int producer = 0; producer < 2; producer++) {
            final int base = producer * 2000;
            group.start("try-producer-" + producer, () -> {
                for (int i = 0; i < 2000; i++)
                    while (!concurrent.offer(base + i)) { group.checkFailure(); Thread.yield(); }
            });
        }
        group.start("try-consumer", () -> {
            for (int i = 0; i < 4000; i++) {
                Integer value;
                while ((value = concurrent.poll()) == null) { group.checkFailure(); Thread.yield(); }
                require(value >= 0 && value < 4000, "Чужой номер в TryQueue");
                require(seen.incrementAndGet(value) == 1, "Дубль в TryQueue");
            }
        });
        group.join();
        for (int i = 0; i < 4000; i++) require(seen.get(i) == 1, "Потеря в TryQueue");
        require(concurrent.poll() == null, "Лишние элементы TryQueue");
        // циклы опроса нужны только для теста offer и poll
        System.out.println("OK: FIFO и 4000 конкурентных сообщений TryQueue");
    }
    private static void blockingTest() throws Exception {
        BlockingQueue<Integer> q = new BlockingQueue<>(1);
        q.put(1);
        Group g = new Group();
        CountDownLatch attempting = new CountDownLatch(1), completed = new CountDownLatch(1);
        g.start("put-full", () -> { attempting.countDown(); q.put(2); completed.countDown(); });
        await(attempting);
        require(!completed.await(60, TimeUnit.MILLISECONDS), "put завершился в полной очереди");
        require(q.take() == 1, "Первый элемент");
        await(completed); g.join();
        require(q.take() == 2, "Второй элемент"); idle(q, 0);
        CountDownLatch got = new CountDownLatch(1);
        Group consumer = new Group();
        consumer.start("take-empty", () -> { require(q.take() == 3, "take"); got.countDown(); });
        require(!got.await(60, TimeUnit.MILLISECONDS), "take завершился в пустой очереди");
        q.put(3); consumer.join(); idle(q, 0);
        System.out.println("OK: ожидание места и элемента");
    }
    private static void transfer(int capacity, int producerCount, int consumerCount, int each) throws Exception {
        require(capacity > 0 && producerCount > 0 && consumerCount > 0 && each > 0, "Параметры должны быть > 0");
        int total = Math.multiplyExact(producerCount, each);
        BlockingQueue<Job> q = new BlockingQueue<>(capacity);
        AtomicIntegerArray seen = new AtomicIntegerArray(total);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Group producers = new Group(failure), consumers = new Group(failure);
        long start = System.nanoTime();
        for (int c = 0; c < consumerCount; c++) {
            consumers.start("consumer-" + c, () -> {
                while (true) {
                    Job job = q.take();
                    if (job.isStop()) return;
                    require(job.id >= 0 && job.id < total, "Чужой номер");
                    require(seen.incrementAndGet(job.id) == 1, "Дубль: " + job.id);
                }
            });
        }
        for (int p = 0; p < producerCount; p++) {
            final int base = p * each;
            producers.start("producer-" + p, () -> {
                for (int i = 0; i < each; i++) q.put(new Job(base + i));
            });
        }
        producers.join(); consumers.checkFailure();
        for (int c = 0; c < consumerCount; c++) q.put(new Job(-1));
        consumers.join();
        for (int i = 0; i < total; i++) require(seen.get(i) == 1, "Потеря: " + i);
        idle(q, 0);
        System.out.printf("OK: %d сообщений без потерь/дублей; capacity=%d; %.1f ms%n",
                total, capacity, (System.nanoTime() - start) / 1e6);
    }
    private static void demo(int capacity, long delayMillis) throws Exception {
        require(capacity > 0 && delayMillis >= 0 && delayMillis <= 1000, "capacity>0, delay=0..1000");
        BlockingQueue<Job> q = new BlockingQueue<>(capacity);
        Group consumers = new Group();
        consumers.start("slow-consumer", () -> {
            while (true) {
                Job job = q.take();
                if (job.isStop()) return;
                Thread.sleep(delayMillis);
                System.out.println("Обработан Job " + job.id);
            }
        });
        for (int i = 0; i < 8; i++) {
            long start = System.nanoTime();
            q.put(new Job(i));
            System.out.printf("put(%d) вернулся через %.1f ms%n", i, (System.nanoTime()-start)/1e6);
        }
        q.put(new Job(-1)); consumers.join(); idle(q, 0);
        System.out.println("OK: демонстрация завершена");
    }
    private static void run(String command, String[] args) throws Exception {
        switch (command) {
            case "deque" -> dequeTest();
            case "try" -> tryTest();
            case "blocking" -> blockingTest();
            case "transfer" -> transfer(args.length > 1 ? Integer.parseInt(args[1]) : 3,
                    args.length > 2 ? Integer.parseInt(args[2]) : 4,
                    args.length > 3 ? Integer.parseInt(args[3]) : 3,
                    args.length > 4 ? Integer.parseInt(args[4]) : 2000);
            case "demo" -> demo(args.length > 1 ? Integer.parseInt(args[1]) : 1,
                    args.length > 2 ? Long.parseLong(args[2]) : 150);
            default -> throw new IllegalArgumentException(command);
        }
    }
    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "all" : args[0];
        if (command.equals("help")) {
            System.out.println("Команды для тестирования очереди");
            System.out.println("java BoundedQueueWorkshop.java deque|try|blocking|demo|transfer|all");
            return;
        }
        // ограничиваем время теста
        Group runner = new Group();
        runner.start("scenario", () -> {
            if (command.equals("all")) {
                for (String step : new String[] {"deque", "try", "blocking", "transfer"}) {
                    System.out.println("=== " + step + " ===");
                    run(step, new String[] {step});
                }
            } else run(command, args);
        });
        runner.join(command.equals("all") ? 90 : 30);
    }
}
