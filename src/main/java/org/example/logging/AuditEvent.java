package org.example.logging;

import java.time.Instant;

public record AuditEvent(long requestId, Instant time, String status, String details) {}
