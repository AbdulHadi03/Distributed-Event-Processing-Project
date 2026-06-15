package com.eventprocessing.service;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Tracks processed eventIds so duplicate Kafka deliveries are silently skipped.
 * Bounded to 100 000 entries to prevent unbounded memory growth.
 */
public class IdempotencyService {

    private static final int MAX_ENTRIES = 100_000;
    private static final IdempotencyService INSTANCE = new IdempotencyService();

    private final Map<String, Boolean> seen = Collections.synchronizedMap(
            new LinkedHashMap<>(256, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > MAX_ENTRIES;
                }
            }
    );

    private IdempotencyService() {}

    public static IdempotencyService getInstance() { return INSTANCE; }

    /** Returns {@code true} if this eventId was already processed (duplicate). */
    public boolean isDuplicate(String eventId) {
        return seen.containsKey(eventId);
    }

    /** Marks an eventId as processed. */
    public void markProcessed(String eventId) {
        seen.put(eventId, Boolean.TRUE);
    }
}
