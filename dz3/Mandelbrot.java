package dz3;

import java.awt.Color;
import java.awt.image.BufferedImage;
import java.io.File;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import javax.imageio.ImageIO;

public class Mandelbrot {
    static final int WIDTH = 1440, HEIGHT = 960;
    static final int LIMIT = 500;

    // ноль означает, что точка осталась в множестве
    static int escape(double a, double b) {
        double x = 0, y = 0;
        for (int k = 1; k <= LIMIT; k++) {
            double nextX = x * x - y * y + a;
            y = 2 * x * y + b;
            x = nextX;
            if (x * x + y * y > 4) return k;
        }
        return 0;
    }

    static int[] calculate(int n) throws InterruptedException {
        if (n < 1) throw new IllegalArgumentException("Число потоков должно быть положительным");
        int[] pixels = new int[WIDTH * HEIGHT];
        AtomicInteger nextRow = new AtomicInteger();
        Thread[] threads = new Thread[n];
        double step = 3.3 / WIDTH;
        for (int i = 0; i < n; i++) {
            threads[i] = new Thread(() -> {
                // распределяем строки между потоками
                int row;
                while ((row = nextRow.getAndIncrement()) < HEIGHT) {
                    double b = (HEIGHT / 2.0 - row - 0.5) * step;
                    for (int col = 0; col < WIDTH; col++) {
                        double a = -2.25 + (col + 0.5) * step;
                        pixels[row * WIDTH + col] = escape(a, b);
                    }
                }
            });
            threads[i].start();
        }
        for (Thread t : threads) t.join();
        return pixels;
    }

    public static void main(String[] args) throws InterruptedException, IOException {
        int n = args.length == 0 ? 6 : Integer.parseInt(args[0]);
        long start = System.nanoTime();
        int[] pixels = calculate(n);
        double time = (System.nanoTime() - start) / 1e6;
        int[] colors = new int[LIMIT + 1];
        colors[0] = 0x060915;
        for (int i = 1; i <= LIMIT; i++) {
            float brightness = (float) (1 - Math.exp(-i / 9.0));
            colors[i] = Color.HSBtoRGB(0.65f - (float) Math.log(i) * 0.14f, 0.78f, brightness);
        }
        BufferedImage image = new BufferedImage(WIDTH, HEIGHT, BufferedImage.TYPE_INT_RGB);
        int inside = 0;
        for (int i = 0; i < pixels.length; i++) {
            if (pixels[i] == 0) inside++;
            image.setRGB(i % WIDTH, i / WIDTH, colors[pixels[i]]);
        }
        ImageIO.write(image, "png", new File("mandelbrot.png"));
        System.out.printf("Потоков %d, вычисление %.2f мс, осталось в круге %d из %d%n",
                n, time, inside, pixels.length);
    }
}
