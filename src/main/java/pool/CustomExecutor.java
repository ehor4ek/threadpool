package pool;

import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;

/**
 * Interface for the custom thread pool.
 * Extends {@link Executor} so it can be used with {@link java.util.concurrent.CompletableFuture}.
 */
public interface CustomExecutor extends Executor {

    /** Submit a Runnable for execution. */
    @Override
    void execute(Runnable command);

    /** Submit a Callable and get a Future for the result. */
    <T> Future<T> submit(Callable<T> callable);

    /**
     * Initiate orderly shutdown: no new tasks accepted,
     * already-queued tasks are executed to completion.
     */
    void shutdown();

    /**
     * Attempt to stop all actively executing tasks and drain queued ones.
     * Returns without waiting for active tasks to finish.
     */
    void shutdownNow();
}
