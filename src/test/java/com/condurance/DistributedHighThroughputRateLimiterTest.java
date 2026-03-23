package com.condurance;

import com.codurance.service.DistributedHighThroughputRateLimiter;
import com.codurance.service.FakeDistributedKeyValueStore;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistributedHighThroughputRateLimiterTest {

    @Test
    void shouldWorkAcrossMultipleLimiterInstances() throws Exception {
        FakeDistributedKeyValueStore sharedStore = new FakeDistributedKeyValueStore();

        try (DistributedHighThroughputRateLimiter limiter1 = new DistributedHighThroughputRateLimiter(sharedStore);
             DistributedHighThroughputRateLimiter limiter2 = new DistributedHighThroughputRateLimiter(sharedStore);
             DistributedHighThroughputRateLimiter limiter3 = new DistributedHighThroughputRateLimiter(sharedStore)) {

            for (int i = 0; i < 100; i++) {
                limiter1.isAllowed("client-x", 1000).join();
                limiter2.isAllowed("client-x", 1000).join();
                limiter3.isAllowed("client-x", 1000).join();
            }

            Thread.sleep(500);

            assertTrue(sharedStore.getCurrentValue("client-x") > 0);
        }
    }

    @Test
    void fakeStoreShouldExpireKeys() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        store.incrementByAndExpire("client-a", 10, 1).get(1, TimeUnit.SECONDS);
        assertEquals(10, store.getCurrentValue("client-a"));

        Thread.sleep(1100);

        assertEquals(0, store.getCurrentValue("client-a"));
    }

    @Test
    void shouldAllowRequestsBelowLimit() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        try (DistributedHighThroughputRateLimiter limiter = new DistributedHighThroughputRateLimiter(store)) {
            for (int i = 0; i < 10; i++) {
                assertTrue(limiter.isAllowed("client-a", 100).get(1, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void shouldEventuallyDenyWhenFarAboveLimit() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        try (DistributedHighThroughputRateLimiter limiter = new DistributedHighThroughputRateLimiter(store)) {
            boolean denied = false;

            for (int i = 0; i < 5000; i++) {
                boolean allowed = limiter.isAllowed("client-a", 50).get(1, TimeUnit.SECONDS);
                if (!allowed) {
                    denied = true;
                    break;
                }
            }

            assertTrue(denied);
        }
    }

    @Test
    void shouldBeThreadSafe() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        try (DistributedHighThroughputRateLimiter limiter = new DistributedHighThroughputRateLimiter(store)) {
            ExecutorService executor = Executors.newFixedThreadPool(16);
            List<Future<Boolean>> futures = new ArrayList<>();

            int totalRequests = 5000;
            int limit = 1000;

            for (int i = 0; i < totalRequests; i++) {
                futures.add(executor.submit(() -> limiter.isAllowed("hot-client", limit).get()));
            }

            int allowed = 0;
            int denied = 0;

            for (Future<Boolean> future : futures) {
                if (future.get()) {
                    allowed++;
                } else {
                    denied++;
                }
            }

            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);

            assertTrue(allowed >= limit);
            assertTrue(denied > 0);
        }
    }
}