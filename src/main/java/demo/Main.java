package demo;

import pool.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demonstration program for {@link CustomThreadPool}.
 *
 * Scenarios covered:
 * <ol>
 *   <li>Normal operation — tasks finish within keepAliveTime.</li>
 *   <li>Overload — more tasks than the pool can absorb; rejection policy fires.</li>
 *   <li>submit() + Future — Callable result retrieved via Future.get().</li>
 *   <li>shutdown() — orderly drain and thread termination.</li>
 * </ol>
 */
public class Main {

    /** A simple named Runnable that sleeps to simulate work. */
    static class SimTask implements Runnable {
        private static final AtomicInteger SEQ = new AtomicInteger(1);
        private final int    id;
        private final long   sleepMs;

        SimTask(long sleepMs) {
            this.id      = SEQ.getAndIncrement();
            this.sleepMs = sleepMs;
        }

        @Override
        public void run() {
            PoolLogger.log("Task", "Task-" + id + " started");
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                PoolLogger.log("Task", "Task-" + id + " interrupted");
                return;
            }
            PoolLogger.log("Task", "Task-" + id + " finished");
        }

        @Override
        public String toString() { return "Task-" + id; }
    }

    // ──────────────────────────────────────────────────────────────────────

    public static void main(String[] args) throws Exception {

        banner("SCENARIO 1 — Normal operation (corePoolSize=2, maxPoolSize=4, queueSize=5)");
        scenario1();

        Thread.sleep(500);

        banner("SCENARIO 2 — Overload with DISCARD rejection policy");
        scenario2();

        Thread.sleep(500);

        banner("SCENARIO 3 — submit() + Future");
        scenario3();

        Thread.sleep(500);

        banner("SCENARIO 4 — shutdownNow() cancels in-flight tasks");
        scenario4();
    }

    // ── Scenario 1 ─────────────────────────────────────────────────────────

    static void scenario1() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("S1-Pool")
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .minSpareThreads(1)
                .keepAliveTime(3, TimeUnit.SECONDS)
                .rejectedHandler(RejectedTaskHandler.callerRuns())
                .build();

        for (int i = 0; i < 6; i++) {
            pool.execute(new SimTask(400));
        }

        // Give tasks time to finish.
        Thread.sleep(3_000);
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
        PoolLogger.log("Main", "Scenario 1 complete.\n");
    }

    // ── Scenario 2 ─────────────────────────────────────────────────────────

    static void scenario2() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("S2-Pool")
                .corePoolSize(2)
                .maxPoolSize(3)
                .queueSize(2)          // intentionally tiny
                .minSpareThreads(0)
                .keepAliveTime(3, TimeUnit.SECONDS)
                .rejectedHandler(RejectedTaskHandler.discard())  // lost tasks
                .build();

        // 10 tasks but pool can handle only ~7 (3 threads × 2 slots + 3 active)
        for (int i = 0; i < 10; i++) {
            pool.execute(new SimTask(600));
        }

        Thread.sleep(4_000);
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
        PoolLogger.log("Main", "Scenario 2 complete.\n");
    }

    // ── Scenario 3 ─────────────────────────────────────────────────────────

    static void scenario3() throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("S3-Pool")
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .minSpareThreads(1)
                .keepAliveTime(3, TimeUnit.SECONDS)
                .build();

        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            final int n = i;
            futures.add(pool.submit(() -> {
                Thread.sleep(200);
                PoolLogger.log("Task", "Callable-" + n + " computed " + (n * n));
                return n * n;
            }));
        }

        int sum = 0;
        for (Future<Integer> f : futures) {
            sum += f.get();
        }
        PoolLogger.log("Main", "Sum of squares 1..5 = " + sum + " (expected 55)");

        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);
        PoolLogger.log("Main", "Scenario 3 complete.\n");
    }

    // ── Scenario 4 ─────────────────────────────────────────────────────────

    static void scenario4() throws InterruptedException {
        CustomThreadPool pool = CustomThreadPool.builder()
                .poolName("S4-Pool")
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .minSpareThreads(1)
                .keepAliveTime(3, TimeUnit.SECONDS)
                .build();

        // Submit long tasks.
        for (int i = 0; i < 4; i++) {
            pool.execute(new SimTask(5_000));
        }

        Thread.sleep(500); // let tasks start
        PoolLogger.log("Main", "Calling shutdownNow() …");
        pool.shutdownNow();
        pool.awaitTermination(5, TimeUnit.SECONDS);
        PoolLogger.log("Main", "Scenario 4 complete.\n");
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    static void banner(String title) {
        System.out.println();
        System.out.println("═".repeat(70));
        System.out.println("  " + title);
        System.out.println("═".repeat(70));
    }
}
