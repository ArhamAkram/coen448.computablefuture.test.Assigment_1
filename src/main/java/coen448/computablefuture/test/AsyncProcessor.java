package coen448.computablefuture.test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class AsyncProcessor {

    // (keep your existing methods)
    // processAsync(...)
    // processAsyncCompletionOrder(...)

    /**
     * Task A — Fail-Fast
     * Uses allOf, propagates exceptions, no partial result.
     */
    public CompletableFuture<String> processAsyncFailFast(
            List<Microservice> services,
            List<String> messages
    ) {
        if (services.size() != messages.size()) {
            CompletableFuture<String> bad = new CompletableFuture<>();
            bad.completeExceptionally(new IllegalArgumentException(
                    "services and messages must have same size"
            ));
            return bad;
        }

        List<CompletableFuture<String>> calls = new ArrayList<>();
        for (int i = 0; i < services.size(); i++) {
            calls.add(services.get(i).retrieveAsync(messages.get(i))); // let failures propagate
        }

        return CompletableFuture.allOf(calls.toArray(new CompletableFuture[0]))
                .thenApply(v -> calls.stream()
                        .map(CompletableFuture::join) // safe only if all succeeded
                        .collect(Collectors.joining(" ")));
    }

    /**
     * Task B — Fail-Partial
     * Handles failures per call, returns successes only, no exception escapes.
     * (Failures are DROPPED. If you prefer markers, see comment inside.)
     */
    public CompletableFuture<List<String>> processAsyncFailPartial(
            List<Microservice> services,
            List<String> messages
    ) {
        if (services.size() != messages.size()) {
            return CompletableFuture.completedFuture(List.of()); // or throw; but must not escape
        }

        List<CompletableFuture<String>> wrapped = new ArrayList<>();
        for (int i = 0; i < services.size(); i++) {
            CompletableFuture<String> f = services.get(i)
                    .retrieveAsync(messages.get(i))
                    .handle((val, ex) -> ex == null ? val : null);
            // If you want markers instead:
            // .handle((val, ex) -> ex == null ? val : "[FAILED]");
            wrapped.add(f);
        }

        return CompletableFuture.allOf(wrapped.toArray(new CompletableFuture[0]))
                .thenApply(v -> wrapped.stream()
                        .map(CompletableFuture::join)
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList()));
    }

    /**
     * Task C — Fail-Soft
     * Uses fallback for failures and ALWAYS completes normally.
     *
     * Risk: masking failures can hide outages/bugs and make bad data look "valid".
     * Consider logging/metrics when fallback is used.
     */
    public CompletableFuture<String> processAsyncFailSoft(
            List<Microservice> services,
            List<String> messages,
            String fallbackValue
    ) {
        if (services.size() != messages.size()) {
            return CompletableFuture.completedFuture(fallbackValue);
        }

        List<CompletableFuture<String>> wrapped = new ArrayList<>();
        for (int i = 0; i < services.size(); i++) {
            wrapped.add(services.get(i)
                    .retrieveAsync(messages.get(i))
                    .exceptionally(ex -> fallbackValue));
        }

        return CompletableFuture.allOf(wrapped.toArray(new CompletableFuture[0]))
                .thenApply(v -> wrapped.stream()
                        .map(CompletableFuture::join)
                        .collect(Collectors.joining(" ")));
    }
    public CompletableFuture<List<String>> processAsyncCompletionOrder(
            List<Microservice> microservices, String message) {

        List<String> completionOrder =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());

        List<java.util.concurrent.CompletableFuture<Void>> futures = microservices.stream()
                .map(ms -> ms.retrieveAsync(message)
                        .thenAccept(completionOrder::add))
                .collect(java.util.stream.Collectors.toList());

        return java.util.concurrent.CompletableFuture.allOf(futures.toArray(new java.util.concurrent.CompletableFuture[0]))
                .thenApply(v -> completionOrder);
    }

}
