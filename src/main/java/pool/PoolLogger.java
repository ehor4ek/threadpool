package pool;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/** Simple synchronised logger used throughout the pool. */
public final class PoolLogger {

    private static final DateTimeFormatter FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private PoolLogger() {}

    public static synchronized void log(String component, String message) {
        System.out.printf("[%s] [%-13s] %s%n",
                LocalTime.now().format(FMT), component, message);
    }
}
