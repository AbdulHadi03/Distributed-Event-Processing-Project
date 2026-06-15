package com.eventprocessing.service;

import com.eventprocessing.model.EventJob;
import com.eventprocessing.model.JobStatus;
import net.logstash.logback.argument.StructuredArguments;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Random;

/**
 * Simulates real work for each event type.
 * 10 % of jobs randomly fail to exercise the retry path.
 */
public class JobProcessor {

    private static final Logger log = LoggerFactory.getLogger(JobProcessor.class);
    private static final JobProcessor INSTANCE = new JobProcessor();
    private static final Random RANDOM = new Random();

    private final JobService jobService = JobService.getInstance();
    private final IdempotencyService idempotency = IdempotencyService.getInstance();

    private JobProcessor() {}

    public static JobProcessor getInstance() { return INSTANCE; }

    public void process(EventJob job) {
        if (idempotency.isDuplicate(job.getEventId())) {
            log.info("Skipping duplicate event",
                    StructuredArguments.kv("eventId", job.getEventId()),
                    StructuredArguments.kv("tenantId", job.getTenantId()));
            return;
        }

        job.setStatus(JobStatus.PROCESSING);
        jobService.save(job);

        boolean success = false;
        Exception lastError = null;

        for (int attempt = 1; attempt <= com.eventprocessing.kafka.KafkaConfig.MAX_RETRIES; attempt++) {
            try {
                doWork(job);
                success = true;
                break;
            } catch (Exception e) {
                lastError = e;
                job.setRetryCount(attempt);
                log.warn("Processing attempt {} failed",
                        attempt,
                        StructuredArguments.kv("eventId", job.getEventId()),
                        StructuredArguments.kv("tenantId", job.getTenantId()),
                        StructuredArguments.kv("error", e.getMessage()));

                if (attempt < com.eventprocessing.kafka.KafkaConfig.MAX_RETRIES) {
                    job.setStatus(JobStatus.RETRYING);
                    jobService.save(job);
                    sleep(com.eventprocessing.kafka.KafkaConfig.RETRY_BACKOFF_MS * attempt);
                }
            }
        }

        if (success) {
            job.setStatus(JobStatus.COMPLETED);
            job.setProcessedAt(Instant.now());
            idempotency.markProcessed(job.getEventId());
            log.info("Job completed",
                    StructuredArguments.kv("eventId", job.getEventId()),
                    StructuredArguments.kv("tenantId", job.getTenantId()),
                    StructuredArguments.kv("eventType", job.getEventType()),
                    StructuredArguments.kv("retries", job.getRetryCount()));
        } else {
            job.setStatus(JobStatus.FAILED);
            job.setErrorMessage(lastError != null ? lastError.getMessage() : "Unknown error");
            job.setProcessedAt(Instant.now());
            log.error("Job failed after {} retries",
                    com.eventprocessing.kafka.KafkaConfig.MAX_RETRIES,
                    StructuredArguments.kv("eventId", job.getEventId()),
                    StructuredArguments.kv("tenantId", job.getTenantId()),
                    StructuredArguments.kv("error", job.getErrorMessage()));
        }
        jobService.save(job);
    }

    private void doWork(EventJob job) throws Exception {
        // Simulate processing time (10–60 ms per event → well above 50 events/min target)
        sleep(10 + RANDOM.nextInt(50));

        // 10 % random failure to demonstrate retries
        if (RANDOM.nextInt(10) == 0) {
            throw new RuntimeException("Simulated transient failure for event " + job.getEventId());
        }

        switch (job.getEventType()) {
            case ORDER_CREATED:
                log.debug("Processing order", StructuredArguments.kv("payload", job.getPayload()));
                break;
            case PAYMENT_PROCESSED:
                log.debug("Processing payment", StructuredArguments.kv("payload", job.getPayload()));
                break;
            case NOTIFICATION_SENT:
                log.debug("Processing notification", StructuredArguments.kv("payload", job.getPayload()));
                break;
        }
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
