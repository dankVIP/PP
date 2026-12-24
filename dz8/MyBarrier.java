package dz8;

import java.util.concurrent.atomic.AtomicIntegerArray;

public class MyBarrier {
    private final int parties;
    private int left;
    private int round;
    private boolean broken;

    public MyBarrier(int parties) {
        if (parties < 1) throw new IllegalArgumentException("Нужен хотя бы один участник");
        this.parties = parties;
        left = parties;
    }

    public synchronized void await() throws InterruptedException {
        if (broken) throw new IllegalStateException("Барьер прерван");
        int current = round;
        try {
            if (Thread.interrupted()) throw new InterruptedException();
            if (--left == 0) {
                left = parties;
                round++;
                notifyAll();
                return;
            }
            // поток может перейти к следующему раунду
            while (current == round && !broken) wait();
        } catch (InterruptedException e) {
            if (round != current) {
                Thread.currentThread().interrupt();
                return;
            }
            // прерывание участника отменяет текущий раунд
            broken = true;
            notifyAll();
            throw e;
        }
        if (round == current && broken) throw new IllegalStateException("Барьер прерван");
    }

    public static void main(String[] args) throws InterruptedException {
        int n = 5, rounds = 100;
        MyBarrier barrier = new MyBarrier(n);
        AtomicIntegerArray arrived = new AtomicIntegerArray(rounds);
        AtomicIntegerArray passed = new AtomicIntegerArray(rounds);
        Thread[] threads = new Thread[n];
        for (int i = 0; i < n; i++) {
            threads[i] = new Thread(() -> {
                try {
                    for (int r = 0; r < rounds; r++) {
                        arrived.incrementAndGet(r);
                        barrier.await();
                        if (arrived.get(r) != n) throw new AssertionError("Ранний выход");
                        passed.incrementAndGet(r);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            threads[i].start();
        }
        for (Thread t : threads) t.join();
        for (int r = 0; r < rounds; r++) {
            if (passed.get(r) != n) throw new AssertionError();
        }
        System.out.println("OK. Потоков " + n + ", раундов " + rounds);
    }
}
