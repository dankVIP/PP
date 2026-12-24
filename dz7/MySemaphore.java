package dz7;

import java.util.ArrayDeque;
import java.util.concurrent.locks.LockSupport;

public class MySemaphore {
    private int permits;
    private final ArrayDeque<Thread> queue = new ArrayDeque<>();

    public MySemaphore(int permits) {
        if (permits < 0) throw new IllegalArgumentException("Отрицательное число разрешений");
        this.permits = permits;
    }

    // будим первого ожидающего при наличии разрешения

    private void signalNext() {
        if (permits > 0 && !queue.isEmpty()) LockSupport.unpark(queue.peekFirst());
    }

    public void acquire() throws InterruptedException {
        Thread me = Thread.currentThread();
        synchronized (this) {
            if (Thread.interrupted()) throw new InterruptedException();
            if (permits > 0 && queue.isEmpty()) {
                permits--;
                return;
            }
            queue.addLast(me);
        }

        while (true) {
            synchronized (this) {
                if (Thread.interrupted()) {
                    queue.remove(me);
                    signalNext();
                    throw new InterruptedException();
                }
                if (queue.peekFirst() == me && permits > 0) {
                    queue.removeFirst();
                    permits--;
                    signalNext();
                    return;
                }
            }
            // повторно проверяем условие после пробуждения
            LockSupport.park(this);
        }
    }

    public synchronized void release() {
        permits = Math.incrementExact(permits);
        signalNext();
    }

    public synchronized int availablePermits() {
        return permits;
    }

    public static void main(String[] args) throws InterruptedException {
        MySemaphore sem = new MySemaphore(3);
        var active = new java.util.concurrent.atomic.AtomicInteger();
        var peak = new java.util.concurrent.atomic.AtomicInteger();
        var done = new java.util.concurrent.atomic.AtomicInteger();
        Thread[] threads = new Thread[12];
        for (int i = 0; i < threads.length; i++) {
            threads[i] = new Thread(() -> {
                try {
                    sem.acquire();
                    try {
                        peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                        Thread.sleep(20);
                        done.incrementAndGet();
                    } finally {
                        active.decrementAndGet();
                        sem.release();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            threads[i].start();
        }
        for (Thread t : threads) t.join();
        if (peak.get() > 3 || done.get() != threads.length || sem.availablePermits() != 3)
            throw new AssertionError();
        System.out.println("Завершено " + done + ", максимум одновременно " + peak);
    }
}
