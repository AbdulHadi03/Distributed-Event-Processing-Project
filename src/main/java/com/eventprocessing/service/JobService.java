package com.eventprocessing.service;

import com.eventprocessing.model.EventJob;
import com.eventprocessing.model.JobStatus;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class JobService {

    private static final JobService INSTANCE = new JobService();

    /** Primary in-memory store: eventId → job */
    private final Map<String, EventJob> jobs = new ConcurrentHashMap<>();

    private JobService() {}

    public static JobService getInstance() { return INSTANCE; }

    public void save(EventJob job) {
        jobs.put(job.getEventId(), job);
    }

    public Optional<EventJob> findById(String eventId) {
        return Optional.ofNullable(jobs.get(eventId));
    }

    public List<EventJob> findAll() {
        return jobs.values().stream()
                .sorted(Comparator.comparing(EventJob::getCreatedAt).reversed())
                .collect(Collectors.toList());
    }

    public List<EventJob> findByTenant(String tenantId) {
        return jobs.values().stream()
                .filter(j -> tenantId.equals(j.getTenantId()))
                .sorted(Comparator.comparing(EventJob::getCreatedAt).reversed())
                .collect(Collectors.toList());
    }

    public Map<String, Long> countByStatus() {
        Map<String, Long> counts = new LinkedHashMap<>();
        for (JobStatus s : JobStatus.values()) {
            counts.put(s.name(), jobs.values().stream()
                    .filter(j -> j.getStatus() == s).count());
        }
        return counts;
    }

    public Map<String, Long> countByTenant() {
        Map<String, Long> counts = new TreeMap<>();
        for (EventJob job : jobs.values()) {
            counts.merge(job.getTenantId(), 1L, Long::sum);
        }
        return counts;
    }

    public long totalCount() { return jobs.size(); }
}
