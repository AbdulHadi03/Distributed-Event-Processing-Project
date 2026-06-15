package com.eventprocessing.validation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.util.Set;
import java.util.stream.Collectors;

public class SchemaValidator {

    private static final Logger log = LoggerFactory.getLogger(SchemaValidator.class);
    private static final SchemaValidator INSTANCE = new SchemaValidator();

    private final JsonSchema schema;
    private final ObjectMapper mapper = new ObjectMapper();

    private SchemaValidator() {
        try (InputStream is = getClass().getResourceAsStream("/schemas/event-job-schema.json")) {
            if (is == null) throw new IllegalStateException("event-job-schema.json not found on classpath");
            schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7).getSchema(is);
        } catch (Exception e) {
            throw new RuntimeException("Failed to load JSON schema", e);
        }
    }

    public static SchemaValidator getInstance() { return INSTANCE; }

    /**
     * Validates a raw JSON string against the event-job schema.
     *
     * @return empty string if valid, otherwise a comma-separated list of violations
     */
    public String validate(String json) {
        try {
            JsonNode node = mapper.readTree(json);
            Set<ValidationMessage> errors = schema.validate(node);
            if (errors.isEmpty()) return "";
            String msg = errors.stream()
                    .map(ValidationMessage::getMessage)
                    .collect(Collectors.joining("; "));
            log.warn("Schema validation failed: {}", msg);
            return msg;
        } catch (Exception e) {
            log.error("Could not parse JSON for validation", e);
            return "Invalid JSON: " + e.getMessage();
        }
    }
}
