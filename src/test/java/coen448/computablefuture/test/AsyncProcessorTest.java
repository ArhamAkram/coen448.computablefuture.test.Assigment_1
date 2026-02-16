package coen448.computablefuture.test;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

public class AsyncProcessorTest {

    // Helper: Java-8-friendly failed future
    private static <T> CompletableFuture<T> failedFuture(Throwable ex) {
        CompletableFuture<T> f = new CompletableFuture<>();
        f.completeExceptionally(ex);
        return f;
    }

    // A controllable Microservice (no Mockito)
    static class StubMicroservice extends Microservice {
        private final CompletableFuture<String> result;

        public StubMicroservice(String serviceId, CompletableFuture<String> result) {
            super(serviceId);
            this.result = result;
        }

        @Override
        public CompletableFuture<String> retrieveAsync(String input) {
            return result; // ignores input on purpose for controlled testing
        }
    }

    @Test
    void failFast_failurePropagates_assertThrows() {
        AsyncProcessor processor = new AsyncProcessor();

        Microservice ok1 = new StubMicroservice("S1", CompletableFuture.completedFuture("OK1"));
        Microservice bad = new StubMicroservice("S2", failedFuture(new RuntimeException("boom")));
        Microservice ok3 = new StubMicroservice("S3", CompletableFuture.completedFuture("OK3"));

        CompletableFuture<String> fut = processor.processAsyncFailFast(
                List.of(ok1, bad, ok3),
                List.of("a", "b", "c")
        );

        assertThrows(ExecutionException.class, () -> fut.get(1, TimeUnit.SECONDS));
    }

    @Test
    void failPartial_partialResultsReturned_noExceptionEscapes() throws Exception {
        AsyncProcessor processor = new AsyncProcessor();

        Microservice ok1 = new StubMicroservice("S1", CompletableFuture.completedFuture("R1"));
        Microservice bad = new StubMicroservice("S2", failedFuture(new RuntimeException("boom")));
        Microservice ok3 = new StubMicroservice("S3", CompletableFuture.completedFuture("R3"));

        CompletableFuture<List<String>> fut = processor.processAsyncFailPartial(
                List.of(ok1, bad, ok3),
                List.of("a", "b", "c")
        );

        List<String> results = fut.get(1, TimeUnit.SECONDS); // timeout required

        // Successes only (failure is dropped)
        assertEquals(2, results.size());
        assertTrue(results.contains("R1"));
        assertTrue(results.contains("R3"));
    }

    @Test
    void failSoft_fallbackValuesUsed_alwaysCompletesNormally() throws Exception {
        AsyncProcessor processor = new AsyncProcessor();

        Microservice ok1 = new StubMicroservice("S1", CompletableFuture.completedFuture("GOOD"));
        Microservice bad = new StubMicroservice("S2", failedFuture(new RuntimeException("boom")));
        String fallback = "<FALLBACK>";

        CompletableFuture<String> fut = processor.processAsyncFailSoft(
                List.of(ok1, bad),
                List.of("a", "b"),
                fallback
        );

        String out = fut.get(1, TimeUnit.SECONDS); // timeout required
        assertTrue(out.contains("GOOD"));
        assertTrue(out.contains(fallback));
    }

    @Test
    void liveness_noDeadlockOrInfiniteWait() {
        AsyncProcessor processor = new AsyncProcessor();

        // Use real Microservice which has small random jitter (0..30ms)
        Microservice s1 = new Microservice("A");
        Microservice s2 = new Microservice("B");
        Microservice s3 = new Microservice("C");

        CompletableFuture<String> fut = processor.processAsyncFailFast(
                List.of(s1, s2, s3),
                List.of("m1", "m2", "m3")
        );

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
            String out = fut.get(1, TimeUnit.SECONDS); // timeout required
            assertNotNull(out);
        });
    }

    @RepeatedTest(10)
    void nondeterminism_completionOrderObserved_notAsserted() throws Exception {
        // You already have this method; we observe/print, do not assert exact order.
        AsyncProcessor processor = new AsyncProcessor();

        Microservice s1 = new Microservice("A");
        Microservice s2 = new Microservice("B");
        Microservice s3 = new Microservice("C");

        List<String> order = processor
                .processAsyncCompletionOrder(List.of(s1, s2, s3), "msg")
                .get(1, TimeUnit.SECONDS); // timeout required

        System.out.println("Observed completion order: " + order);

        // Minimal sanity checks only
        assertEquals(3, order.size());
        assertTrue(order.stream().anyMatch(x -> x.startsWith("A:")));
        assertTrue(order.stream().anyMatch(x -> x.startsWith("B:")));
        assertTrue(order.stream().anyMatch(x -> x.startsWith("C:")));
    }
}
