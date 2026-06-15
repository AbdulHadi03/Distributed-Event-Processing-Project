package com.eventprocessing.kafka;

import com.eventprocessing.model.EventJob;
import com.eventprocessing.service.JobProcessor;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import net.logstash.logback.argument.StructuredArguments;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Multi-threaded Kafka consumer that:
 * - Uses a single KafkaConsumer thread for polling (Kafka consumers are not thread-safe)
 * - Dispatches each partition's records to a dedicated single-thread executor,
 *   achieving parallelism across tenants while preserving per-partition (per-tenant) ordering.
 */
public class EventConsumer implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);

    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper mapper;
    private final JobProcessor processor = JobProcessor.getInstance();
    private final AtomicBoolean running = new AtomicBoolean(false);

    /** One single-thread executor per partition — ensures per-tenant ordering. */
    private final Map<Integer, ExecutorService> partitionExecutors = new ConcurrentHashMap<>();

    public EventConsumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,  KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,           KafkaConfig.CONSUMER_GROUP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,  "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,   "100");

        consumer = new KafkaConsumer<>(props);
        mapper   = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    @Override
    public void run() {
        running.set(true);
        consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC));
        log.info("EventConsumer started, subscribed to topic '{}'", KafkaConfig.TOPIC);

        try {
            while (running.get()) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(KafkaConfig.POLL_TIMEOUT_MS));

                if (records.isEmpty()) continue;

                // Group by partition and dispatch to per-partition (per-tenant) executor
                Map<Integer, List<ConsumerRecord<String, String>>> byPartition = new LinkedHashMap<>();
                for (ConsumerRecord<String, String> record : records) {
                    byPartition.computeIfAbsent(record.partition(), k -> new ArrayList<>()).add(record);
                }

                List<Future<?>> futures = new ArrayList<>();
                for (Map.Entry<Integer, List<ConsumerRecord<String, String>>> entry : byPartition.entrySet()) {
                    ExecutorService exec = partitionExecutors.computeIfAbsent(
                            entry.getKey(),
                            k -> Executors.newSingleThreadExecutor(r -> {
                                Thread t = new Thread(r, "partition-worker-" + k);
                                t.setDaemon(true);
                                return t;
                            })
                    );
                    List<ConsumerRecord<String, String>> batch = entry.getValue();
                    futures.add(exec.submit(() -> {
                        for (ConsumerRecord<String, String> record : batch) {
                            handleRecord(record);
                        }
                    }));
                }

                // Wait for all partition batches to finish before committing offsets
                for (Future<?> f : futures) {
                    try { f.get(); } catch (ExecutionException | InterruptedException e) {
                        log.error("Partition worker error", e);
                    }
                }

                consumer.commitSync();
                log.debug("Committed offsets for {} records across {} partitions",
                        records.count(), byPartition.size());
            }
        } catch (Exception e) {
            if (running.get()) log.error("Consumer loop terminated unexpectedly", e);
        } finally {
            consumer.close();
            partitionExecutors.values().forEach(ExecutorService::shutdown);
            log.info("EventConsumer shut down");
        }
    }

    private void handleRecord(ConsumerRecord<String, String> record) {
        try {
            EventJob job = mapper.readValue(record.value(), EventJob.class);
            log.debug("Received event",
                    StructuredArguments.kv("eventId",   job.getEventId()),
                    StructuredArguments.kv("tenantId",  job.getTenantId()),
                    StructuredArguments.kv("partition", record.partition()),
                    StructuredArguments.kv("offset",    record.offset()));
            processor.process(job);
        } catch (Exception e) {
            log.error("Failed to deserialize record at offset {}", record.offset(), e);
        }
    }

    public void stop() {
        running.set(false);
        consumer.wakeup();
    }
}
