package com.eventprocessing.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public class EventJob {

    private String eventId;
    private String tenantId;
    private EventType eventType;
    private Map<String, Object> payload;
    private volatile JobStatus status;
    private Instant createdAt;
    private volatile Instant processedAt;
    private volatile int retryCount;
    private volatile String errorMessage;

    // For Jackson deserialization
    public EventJob() {}

    public EventJob(String tenantId, EventType eventType, Map<String, Object> payload) {
        this.eventId   = UUID.randomUUID().toString();
        this.tenantId  = tenantId;
        this.eventType = eventType;
        this.payload   = payload;
        this.status    = JobStatus.QUEUED;
        this.createdAt = Instant.now();
        this.retryCount = 0;
    }

    // ---- getters ----

    public String getEventId()        { return eventId; }
    public String getTenantId()       { return tenantId; }
    public EventType getEventType()   { return eventType; }
    public Map<String, Object> getPayload() { return payload; }
    public JobStatus getStatus()      { return status; }
    public Instant getCreatedAt()     { return createdAt; }
    public Instant getProcessedAt()   { return processedAt; }
    public int getRetryCount()        { return retryCount; }
    public String getErrorMessage()   { return errorMessage; }

    // ---- setters ----

    public void setEventId(String eventId)       { this.eventId = eventId; }
    public void setTenantId(String tenantId)     { this.tenantId = tenantId; }
    public void setEventType(EventType eventType){ this.eventType = eventType; }
    public void setPayload(Map<String, Object> payload) { this.payload = payload; }
    public void setStatus(JobStatus status)      { this.status = status; }
    public void setCreatedAt(Instant createdAt)  { this.createdAt = createdAt; }
    public void setProcessedAt(Instant t)        { this.processedAt = t; }
    public void setRetryCount(int n)             { this.retryCount = n; }
    public void setErrorMessage(String msg)      { this.errorMessage = msg; }

    @Override
    public String toString() {
        return "EventJob{eventId='" + eventId + "', tenant='" + tenantId +
               "', type=" + eventType + ", status=" + status + "}";
    }
}
