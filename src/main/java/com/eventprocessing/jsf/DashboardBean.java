package com.eventprocessing.jsf;

import com.eventprocessing.kafka.EventProducer;
import com.eventprocessing.model.EventJob;
import com.eventprocessing.model.EventType;
import com.eventprocessing.service.JobService;

import javax.faces.application.FacesMessage;
import javax.faces.bean.ManagedBean;
import javax.faces.bean.ViewScoped;
import javax.faces.context.FacesContext;
import java.io.Serializable;
import java.util.*;

@ManagedBean(name = "dashboardBean")
@ViewScoped
public class DashboardBean implements Serializable {

    private final JobService    jobService = JobService.getInstance();
    private final EventProducer producer   = EventProducer.getInstance();

    // Form fields
    private String   tenantId;
    private String   eventType  = "ORDER_CREATED";
    private String   payloadKey = "orderId";
    private String   payloadVal = "12345";

    // Filter
    private String filterTenant;

    public List<EventJob> getJobs() {
        List<EventJob> all = (filterTenant != null && !filterTenant.isBlank())
                ? jobService.findByTenant(filterTenant.trim())
                : jobService.findAll();
        return all;
    }

    public long getTotalCount()     { return jobService.totalCount(); }
    public Map<String, Long> getStatusCounts()  { return jobService.countByStatus(); }
    public Map<String, Long> getTenantCounts()  { return jobService.countByTenant(); }
    public String[] getEventTypes() {
        return Arrays.stream(EventType.values()).map(Enum::name).toArray(String[]::new);
    }

    /** Called from the JSF submit button */
    public void submitJob() {
        if (tenantId == null || tenantId.isBlank()) {
            addError("Tenant ID is required");
            return;
        }
        if (!tenantId.matches("^[a-zA-Z0-9_-]+$")) {
            addError("Tenant ID may only contain letters, digits, - and _");
            return;
        }
        try {
            EventType type = EventType.valueOf(eventType);
            Map<String, Object> payload = new LinkedHashMap<>();
            if (payloadKey != null && !payloadKey.isBlank()) {
                payload.put(payloadKey.trim(), payloadVal != null ? payloadVal.trim() : "");
            }

            EventJob job = new EventJob(tenantId.trim(), type, payload);
            jobService.save(job);
            producer.send(job);

            FacesContext.getCurrentInstance().addMessage(null,
                    new FacesMessage(FacesMessage.SEVERITY_INFO,
                            "Job enqueued", "ID: " + job.getEventId()));
        } catch (IllegalArgumentException e) {
            addError("Invalid event type: " + eventType);
        } catch (Exception e) {
            addError("Failed to submit job: " + e.getMessage());
        }
    }

    private void addError(String msg) {
        FacesContext.getCurrentInstance().addMessage(null,
                new FacesMessage(FacesMessage.SEVERITY_ERROR, msg, null));
    }

    // ---- getters / setters for form fields ----

    public String getTenantId()   { return tenantId; }
    public void   setTenantId(String v) { this.tenantId = v; }
    public String getEventType()  { return eventType; }
    public void   setEventType(String v) { this.eventType = v; }
    public String getPayloadKey() { return payloadKey; }
    public void   setPayloadKey(String v) { this.payloadKey = v; }
    public String getPayloadVal() { return payloadVal; }
    public void   setPayloadVal(String v) { this.payloadVal = v; }
    public String getFilterTenant()  { return filterTenant; }
    public void   setFilterTenant(String v) { this.filterTenant = v; }
}
