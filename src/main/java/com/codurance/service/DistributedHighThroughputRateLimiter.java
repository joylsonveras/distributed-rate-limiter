package com.codurance.service;

import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class DistributedHighThroughputRateLimiter implements AutoCloseable {

    private static final int WINDOW_SECONDS = 60;
    private static final int FLUSH_BATCH_SIZE = 10;
    private static final long FLUSH_INTERVAL_MILLIS = 5;
    private static final long STALE_STATE_TTL_MILLIS = TimeUnit.MINUTES.toMillis(5);

    private final DistributedKeyValueStore store;
    private final ConcurrentHashMap<String, ClientState> clientStates = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler;

    public DistributedHighThroughputRateLimiter(DistributedKeyValueStore store) {
        this.store = store;

        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "rate-limiter-flusher");
            thread.setDaemon(true);
            return thread;
        });

        this.scheduler.scheduleAtFixedRate(
                this::flushAllSafely,
                FLUSH_INTERVAL_MILLIS,
                FLUSH_INTERVAL_MILLIS,
                TimeUnit.MILLISECONDS
        );
    }

    public CompletableFuture<Boolean> isAllowed(String key, int limit) {
        if (key == null || key.isBlank())
            return CompletableFuture.failedFuture(new IllegalArgumentException("key must not be null or blank"));

        if (limit <= 0)
            return CompletableFuture.completedFuture(false);

        ClientState state = clientStates.computeIfAbsent(key, ignored -> new ClientState());
        state.lastSeenMillis.set(System.currentTimeMillis());

        long localCount = state.localPendingCount.incrementAndGet();

        long estimatedTotal = state.lastSyncedGlobalCount.get() + state.inFlightFlushCount.get() + localCount;

        if (localCount >= FLUSH_BATCH_SIZE)
            flushAsync(key, state);

        return CompletableFuture.completedFuture(estimatedTotal <= limit);
    }

    private void flushAllSafely() {
        try {
            for (Map.Entry<String, ClientState> entry : clientStates.entrySet()) {
                flushAsync(entry.getKey(), entry.getValue());
            }
            cleanupStaleStates();
        } catch (Throwable t) {
            log.error("Unexpected error while flushing rate limiter state", t);
        }
    }

    private void flushAsync(String key, ClientState state) {
        if (!state.flushInProgress.compareAndSet(false, true))
            return;

        long delta = state.localPendingCount.getAndSet(0);

        if (delta == 0) {
            state.flushInProgress.set(false);
            return;
        }

        state.inFlightFlushCount.addAndGet(delta);

        CompletableFuture<Integer> future;
        try {
            future = store.incrementByAndExpire(key, Math.toIntExact(delta), WINDOW_SECONDS);
        } catch (Exception e) {
            state.inFlightFlushCount.addAndGet(-delta);
            state.localPendingCount.addAndGet(delta);
            state.flushInProgress.set(false);
            return;
        }

        future.whenComplete((newGlobalValue, error) -> {
            try {
                state.inFlightFlushCount.addAndGet(-delta);

                if (error == null && newGlobalValue != null) {
                    state.lastSyncedGlobalCount.set(newGlobalValue);
                } else {
                    state.localPendingCount.addAndGet(delta);
                }
            } finally {
                state.flushInProgress.set(false);
            }
        });
    }

    private void cleanupStaleStates() {
        long now = System.currentTimeMillis();

        for (Map.Entry<String, ClientState> entry : clientStates.entrySet()) {
            String key = entry.getKey();
            ClientState state = entry.getValue();

            boolean stale = (now - state.lastSeenMillis.get()) > STALE_STATE_TTL_MILLIS;
            boolean noPendingWork = state.localPendingCount.get() == 0;
            boolean noInFlightWork = state.inFlightFlushCount.get() == 0;
            boolean notFlushing = !state.flushInProgress.get();

            if (stale && noPendingWork && noInFlightWork && notFlushing)
                clientStates.remove(key, state);
        }
    }

    @Override
    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS))
                scheduler.shutdownNow();

        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.warn("Rate limiter scheduler shut down");
    }

    private static final class ClientState {
        private final AtomicLong localPendingCount = new AtomicLong(0);
        private final AtomicLong inFlightFlushCount = new AtomicLong(0);
        private final AtomicLong lastSyncedGlobalCount = new AtomicLong(0);
        private final AtomicBoolean flushInProgress = new AtomicBoolean(false);
        private final AtomicLong lastSeenMillis = new AtomicLong(System.currentTimeMillis());
    }
}