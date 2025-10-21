package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.UUID;

@Service
public class ExportService {

    private final PatientRepository patientRepository;

    public ExportService(PatientRepository patientRepository) {
        this.patientRepository = patientRepository;
    }

    // Accepts payload { filters: {...}, columns: [...], schedule?: "..."} and returns jobId/statusEndpoint
    public Mono<Map<String, Object>> exportPatientList(Map<String, Object> payload) {
        // For now return a job stub. Real implementation would schedule a job and stream to storage.
        String jobId = UUID.randomUUID().toString();
        String status = "/api/export/patients/status/" + jobId;
        return Mono.just(Map.of("jobId", jobId, "statusEndpoint", status));
    }
}