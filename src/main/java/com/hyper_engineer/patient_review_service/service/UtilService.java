package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.MedicalTestRepository;
import com.hyper_engineer.patient_review_service.repository.PatientDiseaseRepository;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class UtilService {

    private final PatientRepository patientRepository;
    private final PatientTestHistoryRepository historyRepository;
    private final PatientDiseaseRepository diseaseRepository;
    private final MedicalTestRepository medicalTestRepository;

    public UtilService(PatientRepository patientRepository,
                       PatientTestHistoryRepository historyRepository,
                       PatientDiseaseRepository diseaseRepository,
                       MedicalTestRepository medicalTestRepository) {
        this.patientRepository = patientRepository;
        this.historyRepository = historyRepository;
        this.diseaseRepository = diseaseRepository;
        this.medicalTestRepository = medicalTestRepository;
    }

    // Active alerts of patients overdue for recommended tests as of asOf
    public Flux<Map<String, Object>> generateOverdueAlerts(Instant asOf) {
        return medicalTestRepository.findAll()
                .flatMap(test ->
                        historyRepository.findAll()
                                .filter(h -> test.getTestName().equals(h.getTestName()))
                                .groupBy(PatientTestHistoryEntity::getPatientId)
                                .flatMap(g -> g
                                        .map(PatientTestHistoryEntity::getTestDate)
                                        .filter(Objects::nonNull)
                                        .reduce((a, b) -> a.isAfter(b) ? a : b)
                                        .defaultIfEmpty(null)
                                        .map(last -> {
                                            Map<String, Object> m = new HashMap<>();
                                            m.put("testName", test.getTestName());
                                            m.put("recommendedMonths", test.getRecommendedFrequencyMonths());
                                            m.put("patientId", g.key());
                                            m.put("lastTestDate", last);
                                            if (last != null) {
                                                Instant due = ZonedDateTime.ofInstant(last, ZoneOffset.UTC).plusMonths(test.getRecommendedFrequencyMonths()).toInstant();
                                                m.put("dueDate", due);
                                                m.put("overdue", due.isBefore(asOf));
                                            } else {
                                                m.put("dueDate", null);
                                                m.put("overdue", true);
                                            }
                                            return m;
                                        })
                                )
                )
                .filter(map -> Boolean.TRUE.equals(map.get("overdue")));
    }

    // Generic trend computation: expects { "testName": "<>", "period": "monthly", "start":"ISO", "end":"ISO" }.
    public Flux<Map<String, Object>> computeTrend(Map<String, Object> payload) {
        String testName = (String) payload.get("testName");
        String period = (String) payload.getOrDefault("period", "monthly");
        String start = (String) payload.get("start");
        String end = (String) payload.get("end");

        if (testName == null || start == null || end == null) {
            return Flux.error(new IllegalArgumentException("payload must include testName, start and end"));
        }

        Instant startInstant = Instant.parse(start);
        Instant endInstant = Instant.parse(end);

        if (!"monthly".equalsIgnoreCase(period)) {
            return Flux.error(new IllegalArgumentException("Only 'monthly' period supported"));
        }

        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .filter(h -> h.getTestDate() != null && !h.getTestDate().isBefore(startInstant) && !h.getTestDate().isAfter(endInstant))
                .collectList()
                .flatMapMany(list -> {
                    Map<String, Long> counts = list.stream()
                            .collect(Collectors.groupingBy(h -> {
                                ZonedDateTime z = ZonedDateTime.ofInstant(h.getTestDate(), ZoneOffset.UTC);
                                return String.format("%d-%02d", z.getYear(), z.getMonthValue());
                            }, Collectors.counting()));
                    List<Map<String, Object>> out = counts.entrySet().stream()
                            .sorted(Map.Entry.comparingByKey())
                            .map(e -> {
                                Map<String, Object> m = new HashMap<>();
                                m.put("period", e.getKey());
                                m.put("count", e.getValue());
                                return m;
                            })
                            .collect(Collectors.toList());
                    return Flux.fromIterable(out);
                });
    }

    // Compute coarse cohort retention. Expects payload { cohortDefinition: { disease: "Type 2 Diabetes" }, testName: "HbA1c", intervals: [3,6,12] }
    public Flux<Map<String, Object>> computeCohortRetention(Map<String, Object> payload) {
        Object cohortObj = payload.get("cohortDefinition");
        if (!(cohortObj instanceof Map)) {
            return Flux.error(new IllegalArgumentException("cohortDefinition object required"));
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> cohort = (Map<String, Object>) cohortObj;
        String disease = (String) cohort.get("disease");
        String testName = (String) payload.get("testName");
        @SuppressWarnings("unchecked")
        List<Integer> intervals = (List<Integer>) payload.getOrDefault("intervals", Collections.emptyList());

        if (disease == null || testName == null || intervals.isEmpty()) {
            return Flux.error(new IllegalArgumentException("disease, testName and intervals are required"));
        }

        return diseaseRepository.findAll()
                .filter(d -> disease.equalsIgnoreCase(d.getDisease()))
                .map(d -> d.getPatientId())
                .distinct()
                .collectList()
                .flatMapMany(pids -> historyRepository.findAll()
                        .filter(h -> pids.contains(h.getPatientId()))
                        .collectList()
                        .flatMapMany(list -> {
                            List<Map<String, Object>> result = new ArrayList<>();
                            for (Integer months : intervals) {
                                Instant cutoff = ZonedDateTime.now(ZoneOffset.UTC).minusMonths(months).toInstant();
                                long retainedCount = list.stream()
                                        .filter(h -> h.getTestDate() != null && !h.getTestDate().isBefore(cutoff) && testName.equals(h.getTestName()))
                                        .map(PatientTestHistoryEntity::getPatientId)
                                        .distinct()
                                        .count();
                                double percent = pids.isEmpty() ? 0.0 : (retainedCount * 100.0 / pids.size());
                                Map<String, Object> m = new HashMap<>();
                                m.put("intervalMonths", months);
                                m.put("retentionCount", retainedCount);
                                m.put("retentionPercent", percent);
                                result.add(m);
                            }
                            return Flux.fromIterable(result);
                        })
                );
    }

    // Time from diagnosis to first test (best-effort heuristic)
    public Flux<Map<String, Object>> timeToFirstTest(String disease, String testName) {
        return diseaseRepository.findAll()
                .filter(d -> disease.equalsIgnoreCase(d.getDisease()))
                .map(d -> d.getPatientId())
                .distinct()
                .flatMap(pid ->
                        historyRepository.findAll()
                                .filter(h -> h.getPatientId().equals(pid))
                                .collectList()
                                .map(list -> {
                                    Optional<Instant> diagnosisApprox = list.stream()
                                            .map(PatientTestHistoryEntity::getTestDate)
                                            .filter(Objects::nonNull)
                                            .min(Comparator.naturalOrder());
                                    Optional<Instant> firstTest = list.stream()
                                            .filter(h -> testName.equals(h.getTestName()))
                                            .map(PatientTestHistoryEntity::getTestDate)
                                            .filter(Objects::nonNull)
                                            .min(Comparator.naturalOrder());
                                    Map<String, Object> m = new HashMap<>();
                                    m.put("patientId", pid);
                                    if (diagnosisApprox.isPresent() && firstTest.isPresent()) {
                                        long days = Math.abs(Duration.between(diagnosisApprox.get(), firstTest.get()).toDays());
                                        m.put("daysFromDiagnosisToFirstTest", days);
                                    } else {
                                        m.put("daysFromDiagnosisToFirstTest", null);
                                    }
                                    return m;
                                })
                );
    }

    // Data health summary: missing fields, duplicates, implausible dates
    public Mono<Map<String, Object>> dataHealthReport(Instant asOf, int sampleSize) {
        return historyRepository.findAll().collectList().map(list -> {
            Map<String, Object> report = new HashMap<>();
            List<Map<String, Object>> missing = new ArrayList<>();
            List<Map<String, Object>> duplicates = new ArrayList<>();
            List<Map<String, Object>> implausible = new ArrayList<>();

            // missing fields
            list.stream().limit(sampleSize).forEach(h -> {
                List<String> missingFields = new ArrayList<>();
                if (h.getPatientId() == null) missingFields.add("patientId");
                if (h.getTestName() == null || h.getTestName().isBlank()) missingFields.add("testName");
                if (h.getTestDate() == null) missingFields.add("testDate");
                if (!missingFields.isEmpty()) {
                    Map<String, Object> m = new HashMap<>();
                    m.put("id", h.getId());
                    m.put("missingFields", missingFields);
                    missing.add(m);
                }
            });

            // duplicates
            Map<String, List<PatientTestHistoryEntity>> grouped = list.stream()
                    .collect(Collectors.groupingBy(h -> String.valueOf(h.getPatientId()) + "|" + h.getTestName() + "|" + String.valueOf(h.getTestDate())));
            grouped.forEach((k, v) -> {
                if (v.size() > 1) {
                    Map<String, Object> d = new HashMap<>();
                    d.put("key", k);
                    d.put("count", v.size());
                    d.put("examples", v.subList(0, Math.min(5, v.size())));
                    duplicates.add(d);
                }
            });

            // implausible dates: dates in future
            list.stream().filter(h -> h.getTestDate() != null && h.getTestDate().isAfter(asOf)).forEach(h -> {
                Map<String, Object> im = new HashMap<>();
                im.put("id", h.getId());
                im.put("testDate", h.getTestDate());
                implausible.add(im);
            });

            report.put("missingFields", missing);
            report.put("duplicates", duplicates);
            report.put("implausibleDates", implausible);
            return report;
        });
    }
}