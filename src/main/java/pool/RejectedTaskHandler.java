package pool;

/**
 * Handler invoked when a task cannot be accepted by the pool
 * (all threads busy and queue full).
 */
@FunctionalInterface
public interface RejectedTaskHandler {

    /**
     * @param task the rejected task
     * @param pool the pool that rejected it (for CallerRuns policy)
     */
    void rejected(Runnable task, CustomThreadPool pool);

    // ── Built-in policies ──────────────────────────────────────────────────

    /**
     * Silently discard the task and log the event.
     * Pro : never blocks the caller.
     * Con : task is lost; caller gets no feedback.
     */
    static RejectedTaskHandler discard() {
        return (task, pool) ->
            PoolLogger.log("Rejected", "Task " + task + " was rejected due to overload! (DISCARDED)");
    }

    /**
     * Run the rejected task in the caller's thread.
     * Pro : task is never lost; provides back-pressure naturally.
     * Con : slows down the submitting thread, which can be undesirable in hot paths.
     */
    static RejectedTaskHandler callerRuns() {
        return (task, pool) -> {
            PoolLogger.log("Rejected", "Task " + task + " rejected — running in caller thread.");
            if (!pool.isShutdown()) {
                task.run();
            }
        };
    }

    /**
     * Throw an exception so the caller is aware of the rejection.
     * Pro : explicit; caller can react programmatically.
     * Con : forces caller to handle the exception.
     */
    static RejectedTaskHandler abort() {
        return (task, pool) -> {
            PoolLogger.log("Rejected", "Task " + task + " was rejected due to overload! (ABORTED)");
            throw new RejectedExecutionException("Task " + task + " rejected — pool overloaded.");
        };
    }
}
