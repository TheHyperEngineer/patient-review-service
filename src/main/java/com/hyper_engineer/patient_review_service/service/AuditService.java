package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class AuditService {

    private final PatientTestHistoryRepository historyRepository;

    public AuditService(PatientTestHistoryRepository historyRepository) {
        this.historyRepository = historyRepository;
    }

    // Produce an audit trail for patient: events are test records with provenance placeholders
    public Flux<Map<String, Object>> patientAuditTrail(UUID patientId) {
        return historyRepository.findAll()
                .filter(h -> h.getPatientId().equals(patientId))
                .map(h -> {
                    Map<String, Object> e = new HashMap<>();
                    e.put("eventType", "TEST_RECORD");
                    e.put("timestamp", h.getTestDate());
                    e.put("source", "patient_test_history");
                    e.put("details", Map.of(
                            "id", h.getId(),
                            "testName", h.getTestName()
                    ));
                    return e;
                })
                .sort((a, b) -> {
                    Instant ta = (Instant) a.get("timestamp");
                    Instant tb = (Instant) b.get("timestamp");
                    return tb.compareTo(ta);
                });
    }
}