package com.eventprocessing.kafka;

public final class KafkaConfig {

    private KafkaConfig() {}

    public static final String BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String TOPIC             = "event-jobs";
    public static final String CONSUMER_GROUP    = "event-processors";

    /** Number of partitions – each tenant hashes to one partition, preserving order. */
    public static final int PARTITION_COUNT = 6;

    public static final int MAX_RETRIES      = 3;
    public static final long RETRY_BACKOFF_MS = 500L;
    public static final long POLL_TIMEOUT_MS  = 200L;
}
