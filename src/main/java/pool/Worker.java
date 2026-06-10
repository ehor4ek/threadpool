package pool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A Worker owns one {@link BlockingQueue} and drains it in a loop.
 * <p>
 * Lifecycle rules:
 * <ul>
 *   <li>If idle longer than {@code keepAliveTime} AND the pool has more threads
 *       than {@code corePoolSize}, the worker terminates itself.</li>
 *   <li>Core workers wait indefinitely for a task (no timeout).</li>
 *   <li>Before executing each task the worker checks the pool's shutdown flag.</li>
 * </ul>
 */
public class Worker implements Runnable {

    private final BlockingQueue<Runnable> queue;
    private final CustomThreadPool pool;
    private final long keepAliveNanos;
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** Approximate number of tasks currently waiting in this worker's queue. */
    public int queueSize() {
        return queue.size();
    }

    /** Expose the queue so the pool can offer tasks directly. */
    public BlockingQueue<Runnable> getQueue() {
        return queue;
    }

    /** Signal this worker to stop after its current task. */
    public void stop() {
        running.set(false);
    }

    public Worker(int queueCapacity, CustomThreadPool pool,
                  long keepAliveTime, TimeUnit timeUnit) {
        this.queue = new LinkedBlockingQueue<>(queueCapacity);
        this.pool = pool;
        this.keepAliveNanos = timeUnit.toNanos(keepAliveTime);
    }

    @Override
    public void run() {
        String name = Thread.currentThread().getName();

        while (running.get()) {
            try {
                Runnable task;

                if (pool.isCore(this)) {
                    // Core workers block indefinitely.
                    task = queue.take();
                } else {
                    // Extra workers time out.
                    task = queue.poll(keepAliveNanos, TimeUnit.NANOSECONDS);
                    if (task == null) {
                        PoolLogger.log("Worker", name + " idle timeout, stopping.");
                        pool.workerTimedOut(this);
                        return;
                    }
                }

                // Check shutdown before executing.
                if (pool.isShutdown() && pool.isShutdownNow()) {
                    PoolLogger.log("Worker", name + " discarding task — shutdownNow in progress.");
                    continue;
                }

                PoolLogger.log("Worker", name + " executes " + task);
                task.run();

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                PoolLogger.log("Worker", name + " interrupted, stopping.");
                return;
            } catch (Exception e) {
                PoolLogger.log("Worker", name + " caught exception: " + e.getMessage());
            }
        }
    }
}
