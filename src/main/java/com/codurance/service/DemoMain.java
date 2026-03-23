package com.codurance.service;

import java.util.Map;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class DemoMain {

    public static void main(String[] args) throws Exception {
        System.out.println("Scenario 1: Single client");
        runSingleHotClientScenario();

        System.out.println();
        System.out.println("Scenario 2: Multiple clients");
        runMultipleClientsScenario();
    }

    private static void runSingleHotClientScenario() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        AtomicInteger allowed = new AtomicInteger();
        AtomicInteger denied = new AtomicInteger();

        long start;
        long end;

        int threads = 64;
        int requestsPerThread = 2_000_000;
        int limit = 250;

        try (DistributedHighThroughputRateLimiter limiter = new DistributedHighThroughputRateLimiter(store)) {

            ExecutorService executor = Executors.newFixedThreadPool(threads);
            try {
                CountDownLatch latch = new CountDownLatch(threads);

                start = System.currentTimeMillis();

                for (int t = 0; t < threads; t++) {
                    executor.submit(() -> {
                        try {
                            for (int i = 0; i < requestsPerThread; i++) {
                                boolean ok = limiter.isAllowed("client-xyz", limit).join();
                                if (ok) {
                                    allowed.incrementAndGet();
                                } else {
                                    denied.incrementAndGet();
                                }
                            }
                        } finally {
                            latch.countDown();
                        }
                    });
                }

                latch.await();
                end = System.currentTimeMillis();
            } finally {
                executor.shutdown();
                executor.awaitTermination(5, TimeUnit.SECONDS);
            }
        }

        Thread.sleep(500);

        System.out.println("limit = " + limit);
        System.out.println("Allowed = " + allowed.get());
        System.out.println("Denied = " + denied.get());
        System.out.println("Store global count (client-xyz) = " + store.getCurrentValue("client-xyz"));
        System.out.println("Elapsed ms = " + (end - start));
    }



    private static void runMultipleClientsScenario() throws Exception {
        FakeDistributedKeyValueStore store = new FakeDistributedKeyValueStore();

        Map<String, Integer> limits = Map.of(
                "client-a", 100_000,
                "client-b", 300_000,
                "client-c", 600_000,
                "client-d", 50_000
        );

        Map<String, AtomicInteger> allowedPerClient = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> deniedPerClient = new ConcurrentHashMap<>();

        for (String client : limits.keySet()) {
            allowedPerClient.put(client, new AtomicInteger());
            deniedPerClient.put(client, new AtomicInteger());
        }

        long start;
        long end;

        try (DistributedHighThroughputRateLimiter limiter = new DistributedHighThroughputRateLimiter(store)) {

            int threads = 64;
            int requestsPerThread = 2_000_000;

            List<String> trafficPattern = List.of(
                    "client-a", "client-a", "client-a", "client-a",
                    "client-b", "client-b", "client-b",
                    "client-c", "client-c",
                    "client-d"
            );

            ExecutorService executor = Executors.newFixedThreadPool(threads);
            try {
                CountDownLatch latch = new CountDownLatch(threads);

                start = System.currentTimeMillis();

                for (int t = 0; t < threads; t++) {
                    final int threadNumber = t;

                    executor.submit(() -> {
                        try {
                            for (int i = 0; i < requestsPerThread; i++) {
                                String client = trafficPattern.get((threadNumber + i) % trafficPattern.size());
                                int limit = limits.get(client);

                                boolean ok = limiter.isAllowed(client, limit).join();

                                if (ok) {
                                    allowedPerClient.get(client).incrementAndGet();
                                } else {
                                    deniedPerClient.get(client).incrementAndGet();
                                }
                            }
                        } finally {
                            latch.countDown();
                        }
                    });
                }

                latch.await();
                end = System.currentTimeMillis();
            } finally {
                executor.shutdown();
                executor.awaitTermination(5, TimeUnit.SECONDS);
            }
        }

        Thread.sleep(500);

        for (String client : limits.keySet()) {
            System.out.println("Client = " + client);
            System.out.println("  Limit = " + limits.get(client));
            System.out.println("  Allowed = " + allowedPerClient.get(client).get());
            System.out.println("  Denied = " + deniedPerClient.get(client).get());
            System.out.println("  Store global count = " + store.getCurrentValue(client));
        }

        System.out.println("Elapsed ms = " + (end - start));
    }
}