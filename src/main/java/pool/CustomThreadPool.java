package pool;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Custom thread pool with per-worker queues and Round-Robin (+ Least-Loaded fallback)
 * task distribution.
 *
 * <h3>Design decisions</h3>
 * <ul>
 *   <li><b>Per-worker queues</b> — each Worker owns its {@link java.util.concurrent.BlockingQueue}.
 *       This avoids contention on a single shared queue and is the model used by
 *       ForkJoinPool and Disruptor-style frameworks.</li>
 *   <li><b>Round-Robin with Least-Loaded fallback</b> — primary assignment rotates through
 *       workers; if the chosen worker's queue is full we scan for the least loaded one
 *       before declaring the pool overloaded.</li>
 *   <li><b>minSpareThreads</b> — after every submission the pool checks whether the number
 *       of idle workers has dropped below {@code minSpareThreads} and starts additional
 *       threads (up to {@code maxPoolSize}) proactively.</li>
 *   <li><b>Rejection policy</b> — pluggable {@link RejectedTaskHandler}; defaults to
 *       CallerRuns which provides natural back-pressure without losing tasks.</li>
 * </ul>
 */
public class CustomThreadPool implements CustomExecutor {

    // ── Configuration ──────────────────────────────────────────────────────
    private final int corePoolSize;
    private final int maxPoolSize;
    private final int queueSize;
    private final int minSpareThreads;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final RejectedTaskHandler rejectedHandler;
    private final PoolThreadFactory threadFactory;

    // ── State ──────────────────────────────────────────────────────────────
    private final ReentrantLock lock = new ReentrantLock();
    private final List<Worker>  workers   = new ArrayList<>();
    private final List<Thread>  threads   = new ArrayList<>();
    private final AtomicInteger rrCounter = new AtomicInteger(0);

    private final AtomicBoolean shutdown    = new AtomicBoolean(false);
    private final AtomicBoolean shutdownNow = new AtomicBoolean(false);

    // ── Constructor ────────────────────────────────────────────────────────

    private CustomThreadPool(Builder b) {
        this.corePoolSize    = b.corePoolSize;
        this.maxPoolSize     = b.maxPoolSize;
        this.queueSize       = b.queueSize;
        this.minSpareThreads = b.minSpareThreads;
        this.keepAliveTime   = b.keepAliveTime;
        this.timeUnit        = b.timeUnit;
        this.rejectedHandler = b.rejectedHandler;
        this.threadFactory   = new PoolThreadFactory(b.poolName);

        // Pre-start core workers.
        for (int i = 0; i < corePoolSize; i++) {
            addWorker(true);
        }
    }

    // ── CustomExecutor API ─────────────────────────────────────────────────

    @Override
    public void execute(Runnable command) {
        if (command == null) throw new NullPointerException("command must not be null");
        if (shutdown.get()) {
            PoolLogger.log("Pool", "Pool is shut down — rejecting task: " + command);
            rejectedHandler.rejected(command, this);
            return;
        }

        if (!offerTask(command)) {
            // Queue full and all workers busy — try to spawn an extra worker.
            boolean spawned = tryAddExtraWorker(command);
            if (!spawned) {
                PoolLogger.log("Rejected", "Task " + command + " was rejected due to overload!");
                rejectedHandler.rejected(command, this);
            }
        }

        ensureSpareThreads();
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) throw new NullPointerException("callable must not be null");
        FutureTask<T> future = new FutureTask<>(callable);
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        shutdown.set(true);
        PoolLogger.log("Pool", "Shutdown initiated — no new tasks accepted.");
    }

    @Override
    public void shutdownNow() {
        shutdown.set(true);
        shutdownNow.set(true);
        PoolLogger.log("Pool", "ShutdownNow initiated — interrupting all workers.");
        lock.lock();
        try {
            for (Thread t : threads) {
                t.interrupt();
            }
        } finally {
            lock.unlock();
        }
    }

    // ── Internal helpers ───────────────────────────────────────────────────

    /**
     * Try to place {@code task} in a worker queue via Round-Robin,
     * falling back to the Least-Loaded worker.
     *
     * @return {@code true} if the task was accepted.
     */
    private boolean offerTask(Runnable task) {
        lock.lock();
        try {
            if (workers.isEmpty()) return false;

            int n = workers.size();
            int start = Math.abs(rrCounter.getAndIncrement() % n);

            // Primary: Round-Robin candidate.
            Worker primary = workers.get(start);
            if (primary.getQueue().offer(task)) {
                PoolLogger.log("Pool", "Task accepted into queue #" + start + ": " + task);
                return true;
            }

            // Fallback: find Least-Loaded worker.
            Worker least = null;
            int    min   = Integer.MAX_VALUE;
            for (Worker w : workers) {
                if (w.queueSize() < min) {
                    min   = w.queueSize();
                    least = w;
                }
            }
            if (least != null && least.getQueue().offer(task)) {
                int idx = workers.indexOf(least);
                PoolLogger.log("Pool", "Task accepted into queue #" + idx
                        + " (least-loaded fallback): " + task);
                return true;
            }

            return false; // all queues full
        } finally {
            lock.unlock();
        }
    }

    /**
     * Spawn one extra (non-core) worker and immediately put {@code task} in its queue.
     */
    private boolean tryAddExtraWorker(Runnable task) {
        lock.lock();
        try {
            if (workers.size() >= maxPoolSize) return false;

            Worker w = addWorker(false);
            boolean offered = w.getQueue().offer(task);
            if (offered) {
                int idx = workers.indexOf(w);
                PoolLogger.log("Pool", "Spawned extra worker; task accepted into queue #" + idx
                        + ": " + task);
            }
            return offered;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Ensure at least {@code minSpareThreads} idle workers exist.
     * A worker is considered "idle" when its queue is empty.
     */
    private void ensureSpareThreads() {
        lock.lock();
        try {
            long idle = workers.stream().filter(w -> w.queueSize() == 0).count();
            while (idle < minSpareThreads && workers.size() < maxPoolSize) {
                addWorker(false);
                idle++;
                PoolLogger.log("Pool", "Added spare worker to meet minSpareThreads=" + minSpareThreads);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Create a new Worker+Thread pair and start it.
     * Must be called while holding {@code lock}.
     */
    private Worker addWorker(boolean core) {
        Worker w = new Worker(queueSize, this, keepAliveTime, timeUnit);
        Thread t = threadFactory.newThread(w);
        workers.add(w);
        threads.add(t);
        t.start();
        return w;
    }

    // ── Callbacks from Worker ──────────────────────────────────────────────

    /** Called by a non-core worker that timed out waiting for a task. */
    void workerTimedOut(Worker w) {
        lock.lock();
        try {
            int idx = workers.indexOf(w);
            if (idx >= 0) {
                workers.remove(idx);
                threads.remove(idx);
            }
        } finally {
            lock.unlock();
        }
    }

    /** Returns true if {@code w} should be treated as a core worker. */
    boolean isCore(Worker w) {
        lock.lock();
        try {
            int idx = workers.indexOf(w);
            return idx >= 0 && idx < corePoolSize;
        } finally {
            lock.unlock();
        }
    }

    public boolean isShutdown()    { return shutdown.get();    }
    public boolean isShutdownNow() { return shutdownNow.get(); }

    /** Wait until all worker threads have finished (for demo/test use). */
    public void awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        lock.lock();
        List<Thread> snapshot;
        try {
            snapshot = new ArrayList<>(threads);
        } finally {
            lock.unlock();
        }
        for (Thread t : snapshot) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            t.join(TimeUnit.NANOSECONDS.toMillis(remaining));
        }
    }

    // ── Builder ────────────────────────────────────────────────────────────

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private String  poolName      = "MyPool";
        private int     corePoolSize  = 2;
        private int     maxPoolSize   = 4;
        private int     queueSize     = 10;
        private int     minSpareThreads = 1;
        private long    keepAliveTime = 5;
        private TimeUnit timeUnit     = TimeUnit.SECONDS;
        private RejectedTaskHandler rejectedHandler = RejectedTaskHandler.callerRuns();

        public Builder poolName(String v)          { this.poolName = v; return this; }
        public Builder corePoolSize(int v)         { this.corePoolSize = v; return this; }
        public Builder maxPoolSize(int v)          { this.maxPoolSize = v; return this; }
        public Builder queueSize(int v)            { this.queueSize = v; return this; }
        public Builder minSpareThreads(int v)      { this.minSpareThreads = v; return this; }
        public Builder keepAliveTime(long v, TimeUnit u) {
            this.keepAliveTime = v; this.timeUnit = u; return this;
        }
        public Builder rejectedHandler(RejectedTaskHandler h) {
            this.rejectedHandler = h; return this;
        }
        public CustomThreadPool build() { return new CustomThreadPool(this); }
    }
}
