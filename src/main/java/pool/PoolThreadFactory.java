package pool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Custom thread factory.
 * <ul>
 *   <li>Assigns deterministic names: {@code <poolName>-worker-N}</li>
 *   <li>Logs creation and termination of each thread.</li>
 *   <li>Marks threads as daemon so they don't block JVM exit after shutdown.</li>
 * </ul>
 */
public class PoolThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger counter = new AtomicInteger(1);

    public PoolThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String name = poolName + "-worker-" + counter.getAndIncrement();
        PoolLogger.log("ThreadFactory", "Creating new thread: " + name);

        Thread t = new Thread(() -> {
            try {
                r.run();
            } finally {
                PoolLogger.log("Worker", name + " terminated.");
            }
        }, name);

        t.setDaemon(true);
        return t;
    }
}
