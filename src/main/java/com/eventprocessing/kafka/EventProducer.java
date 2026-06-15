package com.eventprocessing.kafka;

import com.eventprocessing.model.EventJob;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import net.logstash.logback.argument.StructuredArguments;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class EventProducer {

    private static final Logger log = LoggerFactory.getLogger(EventProducer.class);
    private static final EventProducer INSTANCE = new EventProducer();

    private final KafkaProducer<String, String> producer;
    private final ObjectMapper mapper;

    private EventProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,  KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        producer = new KafkaProducer<>(props);
        mapper   = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    public static EventProducer getInstance() { return INSTANCE; }

    /**
     * Produces an EventJob to Kafka, keyed by tenantId so all events for the same
     * tenant always land on the same partition — preserving per-tenant ordering.
     */
    public void send(EventJob job) {
        try {
            String value = mapper.writeValueAsString(job);
            // Key = tenantId → deterministic partition assignment
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(KafkaConfig.TOPIC, job.getTenantId(), value);

            producer.send(record, (meta, ex) -> {
                if (ex != null) {
                    log.error("Failed to produce event",
                            StructuredArguments.kv("eventId", job.getEventId()),
                            StructuredArguments.kv("tenantId", job.getTenantId()),
                            ex);
                } else {
                    log.info("Event produced",
                            StructuredArguments.kv("eventId",   job.getEventId()),
                            StructuredArguments.kv("tenantId",  job.getTenantId()),
                            StructuredArguments.kv("eventType", job.getEventType()),
                            StructuredArguments.kv("partition", meta.partition()),
                            StructuredArguments.kv("offset",    meta.offset()));
                }
            });
        } catch (Exception e) {
            log.error("Serialization error for event {}", job.getEventId(), e);
            throw new RuntimeException("Failed to serialize event", e);
        }
    }

    public void close() {
        producer.flush();
        producer.close();
    }
}
