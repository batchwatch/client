package dev.batchwatch;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * On-disk spool for measurements that could not be delivered.
 *
 * <p>A measurement is worth most precisely when the network is misbehaving, so
 * that is the worst possible moment to lose one. Undeliverable
 * <em>finished</em> measurements are therefore written to a JSONL file and
 * replayed later through {@code POST /v1/calls/complete}.
 *
 * <p>The file format is one JSON object per line, in exactly the shape
 * {@code /v1/calls/complete} accepts. It is the same format in the Python,
 * Ruby, PHP, TypeScript and .NET clients, so a spool file written by one can be
 * flushed by another.
 *
 * <p>Replay requires an API key: {@code /v1/calls/complete} takes the caller's
 * own timestamps and is closed to anonymous callers for that reason. A client
 * without a token therefore does not spool at all - a file no one can send is
 * just a disk leak.
 *
 * <p>Threads are handled with a lock; separate processes sharing one spool file
 * are not. Appending from several processes almost always goes fine, but two
 * processes draining the same file at the same time can send the same
 * measurement twice. Give each process its own {@code BATCHWATCH_SPOOL} if it
 * matters.
 */
public final class Spool {

    private final Path path;
    private final Path pending;
    private final long maxBytes;
    private final Consumer<String> logger;

    // The measurements come from background threads, one per finished call.
    // Without the lock two concurrent completions lose one of themselves:
    // "find the end, write" is not atomic. Seen in a test with three at once:
    // only two lines got through.
    private final ReentrantLock lock = new ReentrantLock();

    public Spool(String path, long maxBytes, Consumer<String> logger) {
        this.path = Paths.get(path);
        this.pending = Paths.get(path + ".pending");
        this.maxBytes = maxBytes;
        this.logger = logger;
    }

    /** Convenience constructor with the default cap (5 MB) and no logger. */
    public Spool(String path) {
        this(path, Fields.MAX_BYTES, null);
    }

    /** Constructor with an explicit cap, no logger. */
    public Spool(String path, long maxBytes) {
        this(path, maxBytes, null);
    }

    public Path path() {
        return path;
    }

    public Path pending() {
        return pending;
    }

    // ------------------------------------------------------------------ write

    /**
     * Store one finished measurement. Returns true if it was stored.
     *
     * <p>Never throws: failing a spool must not be worse than the network error
     * that triggered the spool.
     */
    public boolean append(Map<String, Object> record) {
        lock.lock();
        try {
            return writeOne(record);
        } catch (Exception e) {
            debug("batchwatch: could not spool: " + e);
            return false;
        } finally {
            lock.unlock();
        }
    }

    private boolean writeOne(Map<String, Object> record) throws IOException {
        if (Files.exists(path) && Files.size(path) >= maxBytes) {
            debug("batchwatch: spool is full (" + path + ") - the measurement is dropped");
            return false;
        }
        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        String line = Json.write(record);
        // "rw" and not plain append: we must be able to READ the last byte.
        // If the file ends mid-line after a crash, the next measurement must
        // not be glued onto it - otherwise we lose not just the half line, but
        // the whole one too.
        try (RandomAccessFile f = new RandomAccessFile(path.toFile(), "rw")) {
            long size = f.length();
            String prefix = "";
            if (size > 0) {
                f.seek(size - 1);
                if (f.read() != '\n') {
                    prefix = "\n";
                }
            }
            f.seek(size);
            // ONE write. If it is split, another writer can slip its line in
            // between the two halves.
            byte[] bytes = (prefix + line + "\n").getBytes(StandardCharsets.UTF_8);
            f.write(bytes);
        }
        debug("batchwatch: measurement spooled to " + path);
        return true;
    }

    // ------------------------------------------------------------------- read

    /**
     * Move everything spooled into the pending file and return it.
     *
     * <p>Returns a list of records. An empty list means there is nothing to
     * send - including when the spool could not be read at all.
     */
    public List<Map<String, Object>> take() {
        lock.lock();
        try {
            return takeAll();
        } catch (Exception e) {
            debug("batchwatch: could not read spool: " + e);
            return new ArrayList<>();
        } finally {
            lock.unlock();
        }
    }

    private List<Map<String, Object>> takeAll() throws IOException {
        List<Map<String, Object>> records = new ArrayList<>();
        records.addAll(readLines(pending));
        records.addAll(readLines(path));
        if (records.isEmpty()) {
            return records;
        }
        // The order is deliberate: write pending BEFORE the source is removed. A
        // crash in between must produce duplicates, not loss - a duplicate can
        // be seen and filtered out, a lost measurement does not exist.
        writeAll(pending, records);
        Files.deleteIfExists(path);
        return records;
    }

    /**
     * Put records back after a partial or failed drain.
     */
    public void keep(List<Map<String, Object>> remaining) {
        lock.lock();
        try {
            if (remaining != null && !remaining.isEmpty()) {
                writeAll(pending, remaining);
            } else {
                Files.deleteIfExists(pending);
            }
        } catch (Exception e) {
            debug("batchwatch: could not write spool back: " + e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Number of records waiting on disk. Best effort, never throws.
     */
    public int size() {
        lock.lock();
        try {
            return readLines(pending).size() + readLines(path).size();
        } catch (Exception e) {
            debug("batchwatch: could not count spool: " + e);
            return 0;
        } finally {
            lock.unlock();
        }
    }

    // ----------------------------------------------------------------- private

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> readLines(Path file) throws IOException {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!Files.exists(file)) {
            return out;
        }
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            line = line.strip();
            if (line.isEmpty()) {
                continue;
            }
            try {
                Object rec = Json.read(line);
                if (rec instanceof Map<?, ?>) {
                    out.add((Map<String, Object>) rec);
                } else {
                    debug("batchwatch: unusable line in spool skipped");
                }
            } catch (RuntimeException e) {
                // A half-written line after a crash. Skip it instead of losing
                // the rest of the file.
                debug("batchwatch: unusable line in spool skipped");
            }
        }
        return out;
    }

    private void writeAll(Path file, List<Map<String, Object>> records) throws IOException {
        Path parent = file.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> p : records) {
            sb.append(Json.write(p)).append('\n');
        }
        Files.write(file, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void debug(String message) {
        if (logger != null) {
            logger.accept(message);
        }
    }
}
