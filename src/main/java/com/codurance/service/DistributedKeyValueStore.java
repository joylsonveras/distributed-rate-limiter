package com.codurance.service;

import java.util.concurrent.CompletableFuture;

public interface DistributedKeyValueStore {
    CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds);
}