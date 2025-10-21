package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.*;

@Service
public class AnalyticsService {

    private final PatientRepository patientRepository;
    private final PatientTestHistoryRepository historyRepository;

    public AnalyticsService(PatientRepository patientRepository,
                            PatientTestHistoryRepository historyRepository) {
        this.patientRepository = patientRepository;
        this.historyRepository = historyRepository;
    }

    // Build a simple ML feature table: counts and recency for requested features
    // payload: { cohortDefinition: { disease: "..." } , windowMonths: 12, features: ["lipid_count_12m","days_since_last_lipid"] }
    public Flux<Map<String, Object>> buildFeatureTable(Map<String, Object> payload) {
        // For simplicity: if cohortDef absent, operate on all patients
        @SuppressWarnings("unchecked")
        Map<String, Object> cohortDef = (Map<String, Object>) payload.get("cohortDefinition");
        int windowMonths = ((Number) payload.getOrDefault("windowMonths", 12)).intValue();
        @SuppressWarnings("unchecked")
        List<String> features = (List<String>) payload.getOrDefault("features", Collections.emptyList());

        // Cutoff instant
        Instant cutoff = java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).minusMonths(windowMonths).toInstant();

        // patientRepository.findAll() is a Flux<PatientEntity>
        // For each patient, compute feature row by using reactive composition (flatMap)
        return patientRepository.findAll()
                .flatMap(p ->
                        historyRepository.findAll()
                                .filter(h -> h.getPatientId().equals(p.getId()) && h.getTestDate() != null && !h.getTestDate().isBefore(cutoff))
                                .collectList()
                                .map(list -> {
                                    Map<String, Object> row = new HashMap<>();
                                    row.put("patientId", p.getId());
                                    Map<String, Object> feat = new HashMap<>();
                                    // example features: parse requested feature names
                                    for (String f : features) {
                                        if (f.contains("_count_")) {
                                            // format like "HbA1c_count_12m" or "HbA1c_count"
                                            String[] parts = f.split("_count_", 2);
                                            String testName = parts[0];
                                            long cnt = list.stream().filter(h -> testName.equalsIgnoreCase(h.getTestName())).count();
                                            feat.put(f, cnt);
                                        } else if (f.startsWith("days_since_last_")) {
                                            String testName = f.replace("days_since_last_", "");
                                            Optional<Instant> last = list.stream()
                                                    .filter(h -> testName.equalsIgnoreCase(h.getTestName()))
                                                    .map(PatientTestHistoryEntity::getTestDate)
                                                    .filter(Objects::nonNull)
                                                    .max(Comparator.naturalOrder());
                                            if (last.isPresent()) {
                                                long days = java.time.Duration.between(last.get(), Instant.now()).toDays();
                                                feat.put(f, days);
                                            } else {
                                                feat.put(f, null);
                                            }
                                        } else {
                                            feat.put(f, null);
                                        }
                                    }
                                    row.put("features", feat);
                                    return row;
                                })
                );
    }

    // Prepare survival inputs: returns a basic metadata object and a small sample dataset map
    public Mono<Map<String, Object>> prepareSurvivalInputs(Map<String, Object> payload) {
        Map<String, Object> meta = new HashMap<>();
        meta.put("datasetUrl", null); // not implementing file storage here
        meta.put("columns", List.of("patientId", "eventDate", "censorDate", "features..."));
        meta.put("rowCount", 0);
        return Mono.just(meta);
    }

    // Lightweight clustering placeholder
    public Mono<Map<String, Object>> clusterPatients(Map<String, Object> payload) {
        Map<String, Object> out = new HashMap<>();
        out.put("clusters", Collections.emptyList());
        out.put("note", "Clustering not implemented in this lightweight service");
        return Mono.just(out);
    }

    // Simple risk scoring placeholder that returns random scores for testing integration
    public Flux<Map<String, Object>> predictMissedTest(Map<String, Object> payload) {
        @SuppressWarnings("unchecked")
        Map<String, Object> patientSubset = (Map<String, Object>) payload.get("patientSubset");
        // For integration, return all patients with a random probability
        return patientRepository.findAll()
                .map(p -> {
                    Map<String, Object> m = new HashMap<>();
                    m.put("patientId", p.getId());
                    m.put("probability", Math.random());
                    m.put("riskBucket", Math.random() > 0.8 ? "high" : (Math.random() > 0.5 ? "medium" : "low"));
                    return m;
                });
    }

    // Export stub: returns a job id and status endpoint (no file streaming)
    public Mono<Map<String, Object>> exportCsvForCohort(Map<String, Object> payload) {
        Map<String, Object> out = new HashMap<>();
        out.put("jobId", UUID.randomUUID().toString());
        out.put("statusEndpoint", "/api/analytics/export-csv/status/" + UUID.randomUUID().toString());
        return Mono.just(out);
    }
}