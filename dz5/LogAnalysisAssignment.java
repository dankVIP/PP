package dz5;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LogAnalysisAssignment {

    public record LogEntry(
            String method,
            String path,
            int status,
            long responseBytes,
            long durationMillis
    ) {}

    public record LogFile(Path path) {}

    public record PathStatistics(
            long requests,
            long successful,
            long errors,
            long responseBytes,
            long totalDurationMillis,
            long maxDurationMillis
    ) {}

    public record Report(
            long totalRequests,
            long successfulRequests,
            long errorRequests,
            long responseBytes,
            long maxDurationMillis
    ) {}

    // отдельный итератор для каждого файла
    public static final class LogFileLines implements Iterator<String>, AutoCloseable {
        private final BufferedReader reader;
        private String next;
        private boolean eof;

        private LogFileLines(Path path) throws IOException {
            reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);
        }

        public static LogFileLines iterator(Path path) throws IOException {
            return new LogFileLines(path);
        }

        public boolean hasNext() {
            if (next == null && !eof) {
                try {
                    next = reader.readLine();
                    eof = next == null;
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return next != null;
        }

        public String next() {
            if (!hasNext()) throw new NoSuchElementException();
            String line = next;
            next = null;
            return line;
        }

        public void close() throws IOException {
            reader.close();
        }
    }

    static LogEntry parseLine(String line) {
        if (line == null || line.isBlank()) throw new IllegalArgumentException("Пустая строка");
        String[] parts = line.trim().split("\\s+");
        if (parts.length != 5) throw new IllegalArgumentException("Ожидалось 5 полей");
        try {
            int status = Integer.parseInt(parts[2]);
            long bytes = Long.parseLong(parts[3]);
            long time = Long.parseLong(parts[4]);
            if (status < 200 || bytes < 0 || time < 0)
                throw new IllegalArgumentException("Недопустимый статус, размер или время");
            return new LogEntry(parts[0], parts[1], status, bytes, time);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Неверное число в строке " + line, e);
        }
    }

    static class Stats {
        long success, errors, bytes, total, max;

        void add(LogEntry e) {
            if (e.status() < 400) success++;
            else errors++;
            bytes += e.responseBytes();
            total += e.durationMillis();
            max = Math.max(max, e.durationMillis());
        }

        PathStatistics snapshot() {
            return new PathStatistics(success + errors, success, errors, bytes, total, max);
        }
    }

    enum Mode { SEQUENTIAL, GLOBAL, PER_URL }

    record Result(Report report, Map<String, PathStatistics> paths, int completeFiles,
                  int readErrors, long lines, long valid, long malformed,
                  int activeFiles, int peak, boolean stopped, List<String> problems) {}

    // данные одного запуска анализа
    static class Analysis {
        private final Mode mode;
        private final Semaphore slots;
        private final Map<String, Stats> stats;
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger peak = new AtomicInteger();
        private final AtomicInteger complete = new AtomicInteger();
        private final AtomicInteger failures = new AtomicInteger();
        private final AtomicLong lines = new AtomicLong();
        private final AtomicLong valid = new AtomicLong();
        private final AtomicLong malformed = new AtomicLong();
        private final Queue<String> problems = new ConcurrentLinkedQueue<>();
        private volatile boolean stopped;
        private long stopAfter = -1; // лимит для теста остановки

        Analysis(Mode mode, int limit) {
            if (limit <= 0) throw new IllegalArgumentException("Лимит должен быть положительным");
            this.mode = mode;
            slots = new Semaphore(limit);
            stats = mode == Mode.PER_URL ? new ConcurrentHashMap<>() : new HashMap<>();
        }

        void requestStop() {
            stopped = true;
        }

        private void add(LogEntry e) {
            if (mode == Mode.GLOBAL) {
                synchronized (stats) {
                    stats.computeIfAbsent(e.path(), key -> new Stats()).add(e);
                }
            } else {
                Stats s = stats.computeIfAbsent(e.path(), key -> new Stats());
                if (mode == Mode.SEQUENTIAL) s.add(e);
                else synchronized (s) {
                    s.add(e);
                }
            }
        }

        private void enter() {
            int count = active.incrementAndGet();
            int old = peak.get();
            while (count > old && !peak.compareAndSet(old, count)) {
                old = peak.get();
            }
        }

        private void read(LogFile file) throws InterruptedException {
            if (stopped) return;
            slots.acquire();
            try {
                enter();
                if (stopped) return;
                int number = 0;
                try (var it = LogFileLines.iterator(file.path())) {
                    while (!stopped && it.hasNext()) {
                        if (stopped) return;
                        String line = it.next();
                        number++;
                        long currentLine = lines.incrementAndGet();
                        if (currentLine == stopAfter) requestStop();
                        try {
                            add(parseLine(line));
                            valid.incrementAndGet();
                        } catch (IllegalArgumentException ex) {
                            // пропускаем повреждённую строку
                            if (malformed.incrementAndGet() <= 3)
                                problems.add(file.path() + ":" + number + " " + ex.getMessage());
                        }
                    }
                    if (stopped) return;
                }
                complete.incrementAndGet();
            } catch (IOException | UncheckedIOException e) {
                failures.incrementAndGet();
                problems.add("Ошибка чтения " + file.path() + " " + e.getMessage());
            } finally {
                active.decrementAndGet();
                slots.release();
            }
        }

        Result run(List<LogFile> files, int workers) throws InterruptedException, ExecutionException {
            if (mode == Mode.SEQUENTIAL) {
                for (LogFile file : files) read(file);
            } else {
                ExecutorService pool = Executors.newFixedThreadPool(workers);
                List<Future<?>> tasks = new ArrayList<>();
                try {
                    for (LogFile file : files) {
                        tasks.add(pool.submit(() -> {
                            read(file);
                            return null;
                        }));
                    }
                    for (Future<?> task : tasks) task.get();
                } catch (InterruptedException e) {
                    requestStop();
                    throw e;
                } finally {
                    requestShutdown(pool);
                }
            }
            return result();
        }

        private void requestShutdown(ExecutorService pool) throws InterruptedException {
            pool.shutdown();
            boolean interrupted = false;
            while (!pool.isTerminated()) {
                try {
                    pool.awaitTermination(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    requestStop();
                    interrupted = true;
                }
            }
            if (interrupted) throw new InterruptedException();
        }

        private Result result() {
            Map<String, PathStatistics> paths = new TreeMap<>();
            long ok = 0, errors = 0, bytes = 0, max = 0;
            for (var entry : stats.entrySet()) {
                PathStatistics s = entry.getValue().snapshot();
                paths.put(entry.getKey(), s);
                ok += s.successful();
                errors += s.errors();
                bytes += s.responseBytes();
                max = Math.max(max, s.maxDurationMillis());
            }
            Report report = new Report(ok + errors, ok, errors, bytes, max);
            return new Result(report, Collections.unmodifiableMap(paths), complete.get(),
                    failures.get(), lines.get(), valid.get(), malformed.get(), active.get(),
                    peak.get(), stopped, List.copyOf(problems));
        }
    }

    static List<LogFile> list(Path dir) throws IOException {
        try (var files = Files.list(dir)) {
            return files.filter(Files::isRegularFile).filter(p -> p.toString().endsWith(".log"))
                    .sorted().map(LogFile::new).toList();
        }
    }

    static void verify(Result r, int limit) {
        if (r.activeFiles() != 0 || r.peak() < 0 || r.peak() > limit ||
                r.lines() != r.valid() + r.malformed() || r.valid() != r.report().totalRequests())
            throw new AssertionError(r);
        for (PathStatistics s : r.paths().values()) {
            if (s.requests() != s.successful() + s.errors() || s.maxDurationMillis() > s.totalDurationMillis())
                throw new AssertionError(s);
        }
    }

    static void print(Result r) {
        System.out.println(r.report());
        System.out.printf("Файлов полностью прочитано %d, ошибок чтения %d, строк %d, корректных %d, " +
                        "повреждено %d, активно %d, максимум %d, остановка %b%n",
                r.completeFiles(), r.readErrors(), r.lines(), r.valid(), r.malformed(),
                r.activeFiles(), r.peak(), r.stopped());
        r.problems().forEach(System.out::println);
    }

    static void compare(List<LogFile> files) throws Exception {
        Result reference = new Analysis(Mode.SEQUENTIAL, 1).run(files, 1);
        verify(reference, 1);
        print(reference);
        for (Mode mode : List.of(Mode.GLOBAL, Mode.PER_URL)) {
            for (int workers : new int[]{1, 4}) {
                for (int limit : new int[]{1, 4}) {
                    double[] times = new double[3];
                    int max = 0;
                    for (int i = -1; i < times.length; i++) {
                        long start = System.nanoTime();
                        Result r = new Analysis(mode, limit).run(files, workers);
                        if (i >= 0) times[i] = (System.nanoTime() - start) / 1e6;
                        verify(r, limit);
                        if (!r.report().equals(reference.report()) || !r.paths().equals(reference.paths())
                                || r.lines() != reference.lines() || r.readErrors() != reference.readErrors()
                                || r.completeFiles() != reference.completeFiles())
                            throw new AssertionError("Расхождение с последовательным отчётом");
                        max = Math.max(max, r.peak());
                    }
                    Arrays.sort(times);
                    System.out.printf("%-10s потоков %d, лимит %d, максимум %d, %.2f мс%n",
                            mode, workers, limit, max, times[1]);
                }
            }
        }
    }

    static void experiments() throws Exception {
        Path dir = Files.createTempDirectory("log-test-");
        try {
            for (int count : new int[]{1, 1000}) {
                System.out.println("Число URL: " + count);
                for (int f = 0; f < 12; f++) {
                    try (BufferedWriter out = Files.newBufferedWriter(dir.resolve(f + ".log"))) {
                        for (int i = 0; i < 5000; i++) {
                            int status = i % 7 == 0 ? 404 : 200;
                            out.write("GET /page/" + (i % count) + " " + status + " 120 8");
                            out.newLine();
                        }
                    }
                }
                compare(list(dir));
            }
            Files.writeString(dir.resolve("bad.log"), "bad line\nGET /test 200 4 5\n");
            List<LogFile> files = new ArrayList<>(list(dir));
            files.add(new LogFile(dir.resolve("missing.log")));
            Result r = new Analysis(Mode.PER_URL, 2).run(files, 4);
            verify(r, 2);
            print(r);
            if (r.valid() != 60001 || r.malformed() != 1 || r.readErrors() != 1 ||
                    r.completeFiles() != 13) throw new AssertionError("Ошибка частичного отчёта");

            Analysis test = new Analysis(Mode.PER_URL, 2);
            // учитываем уже начатую строку

            test.stopAfter = 100;
            Result partial = test.run(list(dir), 4);
            verify(partial, 2);
            print(partial);
            if (!partial.stopped() || partial.lines() < 100 || partial.lines() >= 60002)
                throw new AssertionError("Не удалось проверить остановку");
        } finally {
            for (LogFile f : list(dir)) Files.delete(f.path());
            Files.delete(dir);
        }
    }

    // создаём тестовые файлы логов
    public static final class GenerateLogs {
        private static final String[] METHODS = {
                "GET", "POST", "PUT", "DELETE"
        };
        private static final String[] PATHS = {
                "/", "/index.html", "/login", "/api/users",
                "/api/orders", "/api/products", "/search", "/health"
        };
        private static final int[] STATUSES = {
                200, 200, 200, 201, 204,
                301, 400, 401, 404, 500
        };

        private GenerateLogs() {}

        public static void generate(
                Path outputDirectory,
                int fileCount,
                int linesPerFile
        ) throws IOException {
            if (fileCount < 0 || linesPerFile < 0) {
                throw new IllegalArgumentException(
                        "Counts must be non-negative"
                );
            }

            Files.createDirectories(outputDirectory);
            Random random = new Random(42);

            for (int fileId = 0; fileId < fileCount; fileId++) {
                Path file = outputDirectory.resolve(
                        "access-%03d.log".formatted(fileId)
                );

                try (BufferedWriter writer = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8
                )) {
                    for (int line = 0; line < linesPerFile; line++) {
                        String method =
                                METHODS[random.nextInt(METHODS.length)];
                        String path =
                                PATHS[random.nextInt(PATHS.length)];
                        int status =
                                STATUSES[random.nextInt(STATUSES.length)];
                        long responseBytes =
                                100L + random.nextInt(100_000);
                        long durationMillis =
                                1L + random.nextInt(500);

                        writer.write(
                                "%s %s %d %d %d%n".formatted(
                                        method,
                                        path,
                                        status,
                                        responseBytes,
                                        durationMillis
                                )
                        );
                    }
                }
            }
        }
    }

    // проверяем генератор и чтение логов
    private static void selfCheck() throws IOException {
        Path directory = Files.createTempDirectory("log-assignment-");
        GenerateLogs.generate(directory, 3, 7);

        int files = 0;
        int lines = 0;

        try (var paths = Files.list(directory)) {
            for (Path path : paths.toList()) {
                files++;
                try (var iterator = LogFileLines.iterator(path)) {
                    while (iterator.hasNext()) {
                        String line = iterator.next();
                        String[] fields = line.trim().split("\\s+");
                        if (fields.length != 5) {
                            throw new AssertionError(
                                    "Unexpected line: " + line
                            );
                        }
                        Integer.parseInt(fields[2]);
                        Long.parseLong(fields[3]);
                        Long.parseLong(fields[4]);
                        lines++;
                    }
                }
            }
        }

        for (LogFile f : list(directory)) Files.delete(f.path());
        Files.delete(directory);
        if (files != 3 || lines != 21) {
            throw new AssertionError(
                    "Expected 3 files and 21 lines, got "
                            + files + " files and " + lines + " lines"
            );
        }

        System.out.println(
                "OK: generated " + files
                        + " files and read " + lines + " lines"
        );
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("generate")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            int fileCount = args.length > 2
                    ? Integer.parseInt(args[2])
                    : 20;
            int linesPerFile = args.length > 3
                    ? Integer.parseInt(args[3])
                    : 1_000;

            GenerateLogs.generate(
                    directory,
                    fileCount,
                    linesPerFile
            );

            System.out.println(
                    "Generated " + fileCount
                            + " files in " + directory
            );
            return;
        }

        if (args.length > 0 && args[0].equals("check")) {
            selfCheck();
            return;
        }

        if (args.length == 0 || args[0].equals("experiment")) {
            experiments();
        } else if (args[0].equals("analyze")) {
            Path dir = args.length > 1 ? Path.of(args[1]) : Path.of("logs");
            int workers = args.length > 2 ? Integer.parseInt(args[2]) : 4;
            int limit = args.length > 3 ? Integer.parseInt(args[3]) : 4;
            Result result = new Analysis(Mode.PER_URL, limit).run(list(dir), workers);
            verify(result, limit);
            print(result);
            result.paths().forEach((path, s) -> System.out.println(path + " " + s));
        } else if (args[0].equals("compare")) {
            compare(list(args.length > 1 ? Path.of(args[1]) : Path.of("logs")));
        } else {
            System.out.println("generate [dir files lines] | check | analyze [dir workers limit] | compare [dir] | experiment");
        }
    }
}