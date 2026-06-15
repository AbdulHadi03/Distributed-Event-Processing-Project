package com.eventprocessing.rest;

import com.eventprocessing.kafka.EventProducer;
import com.eventprocessing.model.EventJob;
import com.eventprocessing.model.EventType;
import com.eventprocessing.service.JobService;
import com.eventprocessing.validation.SchemaValidator;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.logstash.logback.argument.StructuredArguments;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.ws.rs.*;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import java.util.*;

@Path("/jobs")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class JobResource {

    private static final Logger log = LoggerFactory.getLogger(JobResource.class);

    private final JobService     jobService  = JobService.getInstance();
    private final EventProducer  producer    = EventProducer.getInstance();
    private final SchemaValidator validator  = SchemaValidator.getInstance();
    private final ObjectMapper   mapper      = new ObjectMapper();

    /** POST /api/jobs — validate, store, produce to Kafka */
    @POST
    public Response submitJob(String body) {
        // 1. Schema validation
        String errors = validator.validate(body);
        if (!errors.isEmpty()) {
            return Response.status(Response.Status.BAD_REQUEST)
                    .entity(Map.of("error", "Schema validation failed", "details", errors))
                    .build();
        }

        try {
            // 2. Parse into a typed model
            @SuppressWarnings("unchecked")
            Map<String, Object> raw = mapper.readValue(body, Map.class);

            EventType eventType;
            try { eventType = EventType.valueOf((String) raw.get("eventType")); }
            catch (IllegalArgumentException e) {
                return Response.status(Response.Status.BAD_REQUEST)
                        .entity(Map.of("error", "Unknown eventType: " + raw.get("eventType")))
                        .build();
            }

            @SuppressWarnings("unchecked")
            Map<String, Object> payload = (Map<String, Object>) raw.get("payload");
            EventJob job = new EventJob((String) raw.get("tenantId"), eventType, payload);

            // Allow client-supplied idempotency key
            if (raw.containsKey("eventId") && raw.get("eventId") != null) {
                job.setEventId((String) raw.get("eventId"));
            }

            // 3. Persist immediately so the dashboard shows QUEUED state right away
            jobService.save(job);

            // 4. Produce to Kafka (async callback)
            producer.send(job);

            log.info("Job enqueued",
                    StructuredArguments.kv("eventId",   job.getEventId()),
                    StructuredArguments.kv("tenantId",  job.getTenantId()),
                    StructuredArguments.kv("eventType", job.getEventType()));

            return Response.accepted(Map.of(
                    "eventId",   job.getEventId(),
                    "tenantId",  job.getTenantId(),
                    "eventType", job.getEventType(),
                    "status",    job.getStatus()
            )).build();

        } catch (Exception e) {
            log.error("Failed to enqueue job", e);
            return Response.serverError()
                    .entity(Map.of("error", "Internal error: " + e.getMessage()))
                    .build();
        }
    }

    /** GET /api/jobs — list all jobs */
    @GET
    public Response listJobs(@QueryParam("tenantId") String tenantId) {
        List<EventJob> result = tenantId != null
                ? jobService.findByTenant(tenantId)
                : jobService.findAll();
        return Response.ok(result).build();
    }

    /** GET /api/jobs/{id} */
    @GET
    @Path("/{id}")
    public Response getJob(@PathParam("id") String id) {
        return jobService.findById(id)
                .map(j -> Response.ok(j).build())
                .orElse(Response.status(Response.Status.NOT_FOUND)
                        .entity(Map.of("error", "Job not found: " + id)).build());
    }

    /** GET /api/jobs/stats */
    @GET
    @Path("/stats")
    public Response stats() {
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("total",      jobService.totalCount());
        stats.put("byStatus",   jobService.countByStatus());
        stats.put("byTenant",   jobService.countByTenant());
        return Response.ok(stats).build();
    }
}
