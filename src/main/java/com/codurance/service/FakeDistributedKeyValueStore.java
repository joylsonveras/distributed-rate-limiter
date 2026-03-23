package com.codurance.service;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class FakeDistributedKeyValueStore implements DistributedKeyValueStore {

    private static final class Entry {
        private final AtomicInteger value = new AtomicInteger(0);
        private volatile long expiresAtMillis;
    }

    private final ConcurrentHashMap<String, Entry> data = new ConcurrentHashMap<>();
    private final Executor executor;

    public FakeDistributedKeyValueStore() {
        this(Executors.newCachedThreadPool());
    }

    public FakeDistributedKeyValueStore(Executor executor) {
        this.executor = executor;
    }

    @Override
    public CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds) {
        return CompletableFuture.supplyAsync(() -> {
            long now = System.currentTimeMillis();

            Entry entry = data.compute(key, (k, existing) -> {
                if (existing == null || existing.expiresAtMillis <= now) {
                    Entry newEntry = new Entry();

                    log.warn("DistributedKeyValueStore foi chamado");

                    newEntry.expiresAtMillis = now + (expirationSeconds * 1000L);
                    return newEntry;
                }
                return existing;
            });

            return entry.value.addAndGet(delta);
        }, executor);
    }

    public int getCurrentValue(String key) {
        long now = System.currentTimeMillis();
        Entry entry = data.get(key);

        if (entry == null)
            return 0;

        if (entry.expiresAtMillis <= now) {
            data.remove(key);
            return 0;
        }

        return entry.value.get();
    }
}