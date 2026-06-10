package pool;

/** Thrown by the abort rejection policy. */
public class RejectedExecutionException extends RuntimeException {
    public RejectedExecutionException(String message) {
        super(message);
    }
}
