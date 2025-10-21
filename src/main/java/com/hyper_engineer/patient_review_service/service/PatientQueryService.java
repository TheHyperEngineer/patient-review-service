package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.MedicalTestEntity;
import com.hyper_engineer.patient_review_service.entity.PatientDiseaseEntity;
import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.MedicalTestRepository;
import com.hyper_engineer.patient_review_service.repository.PatientDiseaseRepository;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import com.hyper_engineer.patient_review_service.util.DateTimeUtils;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.*;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class PatientQueryService {

    private final PatientRepository patientRepository;
    private final PatientTestHistoryRepository historyRepository;
    private final PatientDiseaseRepository diseaseRepository;
    private final MedicalTestRepository medicalTestRepository;
    private final R2dbcEntityTemplate template;

    public PatientQueryService(PatientRepository patientRepository,
                               PatientTestHistoryRepository historyRepository,
                               PatientDiseaseRepository diseaseRepository,
                               MedicalTestRepository medicalTestRepository,
                               R2dbcEntityTemplate template) {
        this.patientRepository = patientRepository;
        this.historyRepository = historyRepository;
        this.diseaseRepository = diseaseRepository;
        this.medicalTestRepository = medicalTestRepository;
        this.template = template;
    }

    // Count tests for a specific patient
    public Mono<Long> countTestsForPatient(UUID patientId) {
        return historyRepository.count()
                .flatMap(total -> historyRepository.findAll()
                        .filter(h -> h.getPatientId().equals(patientId))
                        .count()
                );
    }

    // List tests ordered by date for a patient
    public Flux<PatientTestHistoryEntity> listTestsForPatient(UUID patientId) {
        return historyRepository.findAll()
                .filter(h -> h.getPatientId().equals(patientId))
                .sort(Comparator.comparing(PatientTestHistoryEntity::getTestDate).reversed());
    }

    // Retrieve patient's diseases and associated test history
    public Mono<Map<String, Object>> getPatientDiseaseAndHistory(UUID patientId) {
        Mono<PatientEntity> patientMono = patientRepository.findById(patientId);
        Flux<PatientDiseaseEntity> diseases = diseaseRepository.findAll()
                .filter(d -> d.getPatientId().equals(patientId));
        Flux<PatientTestHistoryEntity> history = historyRepository.findAll()
                .filter(h -> h.getPatientId().equals(patientId))
                .sort(Comparator.comparing(PatientTestHistoryEntity::getTestDate).reversed());

        return Mono.zip(patientMono.defaultIfEmpty(new PatientEntity()), diseases.collectList(), history.collectList())
                .map(t -> {
                    PatientEntity p = t.getT1();
                    List<PatientDiseaseEntity> ds = t.getT2();
                    List<PatientTestHistoryEntity> hs = t.getT3();
                    Map<String, Object> map = new HashMap<>();
                    map.put("patient", p);
                    map.put("diseases", ds);
                    map.put("history", hs);
                    return map;
                });
    }

    // Find patients with no tests in given time window (since 'since' Instant)
    public Flux<PatientEntity> patientsWithNoTestsSince(Instant since) {
        // find all patient ids that have any test after 'since', then exclude them
        return historyRepository.findAll()
                .filter(h -> h.getTestDate() != null && h.getTestDate().isAfter(since))
                .map(PatientTestHistoryEntity::getPatientId)
                .collect(Collectors.toSet())
                .flatMapMany(seen -> patientRepository.findAll()
                        .filter(p -> !seen.contains(p.getId()))
                );
    }

    // Get most recent test date and type for a patient
    public Mono<Map<String, Object>> mostRecentTestForPatient(UUID patientId) {
        return historyRepository.findAll()
                .filter(h -> h.getPatientId().equals(patientId))
                .collectList()
                .map(list -> {
                    list.sort(Comparator.comparing(PatientTestHistoryEntity::getTestDate).reversed());
                    if (list.isEmpty()) return Map.of("patientId", patientId, "mostRecent", null);
                    PatientTestHistoryEntity recent = list.get(0);
                    return Map.of("patientId", patientId, "testName", recent.getTestName(), "testDate", recent.getTestDate());
                });
    }

    // Identify patients overdue for a specific recommended test
    public Flux<Map<String, Object>> patientsOverdueForTest(String testName, Instant asOf) {
        // load recommended frequency
        Mono<MedicalTestEntity> testMono = medicalTestRepository.findById(testName);
        return testMono.flatMapMany(mt -> {
            int freqMonths = mt.getRecommendedFrequencyMonths();
            // for each patient, find last test_date of that test, and compare
            return patientRepository.findAll()
                    .flatMap(p -> historyRepository.findAll()
                            .filter(h -> h.getPatientId().equals(p.getId()) && testName.equals(h.getTestName()))
                            .collectList()
                            .map(list -> {
                                Optional<Instant> last = list.stream()
                                        .map(PatientTestHistoryEntity::getTestDate)
                                        .filter(Objects::nonNull)
                                        .max(Comparator.naturalOrder());
                                boolean overdue;
                                Instant dueDate = null;
                                if (last.isPresent()) {
                                    dueDate = DateTimeUtils.addMonthsToInstant(last.get(), freqMonths);
                                    overdue = dueDate.isBefore(asOf);
                                } else {
                                    // never tested => overdue
                                    overdue = true;
                                }
                                Map<String, Object> out = new HashMap<>();
                                out.put("patientId", p.getId());
                                out.put("patientName", p.getName());
                                out.put("lastTestDate", last.orElse(null));
                                out.put("dueDate", dueDate);
                                out.put("overdue", overdue);
                                return out;
                            }));
        });
    }

    // Return patients with single disease vs multiple
    public Mono<Map<String, List<PatientEntity>>> patientsByDiseaseCount() {
        return diseaseRepository.findAll()
                .collectList()
                .flatMap(list -> {
                    Map<UUID, Long> counts = list.stream()
                            .collect(Collectors.groupingBy(PatientDiseaseEntity::getPatientId, Collectors.counting()));
                    return patientRepository.findAll().collectList().map(pList -> {
                        List<PatientEntity> single = new ArrayList<>();
                        List<PatientEntity> multi = new ArrayList<>();
                        for (PatientEntity p : pList) {
                            long c = counts.getOrDefault(p.getId(), 0L);
                            if (c <= 1) single.add(p);
                            else multi.add(p);
                        }
                        return Map.of("singleDisease", single, "multiDisease", multi);
                    });
                });
    }

    // List patients whose test mix aligns with a particular disease (disease->expected tests supplied)
    public Flux<PatientEntity> patientsWithDiseaseTestMix(String disease, List<String> requiredTests) {
        return diseaseRepository.findAll()
                .filter(d -> disease.equalsIgnoreCase(d.getDisease()))
                .map(PatientDiseaseEntity::getPatientId)
                .distinct()
                .flatMap(pid -> {
                    return historyRepository.findAll()
                            .filter(h -> h.getPatientId().equals(pid) && requiredTests.contains(h.getTestName()))
                            .collectList()
                            .filter(list -> !list.isEmpty())
                            .flatMapMany(list -> patientRepository.findById(pid).flux());
                });
    }

    // Utility: build set of patientIds that have a given test
    public Flux<Map<String, Object>> patientsWhoReceivedTest(String testName) {
        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .groupBy(PatientTestHistoryEntity::getPatientId)
                .flatMap(g -> g.count().flatMapMany(cnt -> patientRepository.findById(g.key()).map(p -> {
                    Map<String, Object> m = new HashMap<>();
                    m.put("patient", p);
                    m.put("count", cnt);
                    return m;
                }).flux()));
    }

    // Test utilization over time (monthly counts) for a test type across all patients between two instants
    public Flux<Map<String, Object>> monthlyUtilization(String testName, YearMonth start, YearMonth end) {
        LocalDate startDate = start.atDay(1);
        LocalDate endDate = end.atEndOfMonth();
        Instant startInstant = startDate.atStartOfDay(ZoneOffset.UTC).toInstant();
        Instant endInstant = endDate.atTime(LocalTime.MAX).atZone(ZoneOffset.UTC).toInstant();

        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .filter(h -> h.getTestDate() != null && !h.getTestDate().isBefore(startInstant) && !h.getTestDate().isAfter(endInstant))
                .collectList()
                .flatMapMany(list -> {
                    Map<YearMonth, Long> counts = list.stream()
                            .map(h -> YearMonth.from(LocalDateTime.ofInstant(h.getTestDate(), ZoneOffset.UTC).toLocalDate()))
                            .collect(Collectors.groupingBy(ym -> ym, Collectors.counting()));
                    List<Map<String, Object>> out = new ArrayList<>();
                    YearMonth cursor = start;
                    while (!cursor.isAfter(end)) {
                        out.add(Map.of("yearMonth", cursor.toString(), "count", counts.getOrDefault(cursor, 0L)));
                        cursor = cursor.plusMonths(1);
                    }
                    return Flux.fromIterable(out);
                });
    }

    // Find duplicated test entries (same patient, same test_name, same timestamp)
    public Flux<Map<String, Object>> findDuplicateTestEntries() {
        return historyRepository.findAll()
                .collectList()
                .flatMapMany(list -> {
                    Map<String, List<PatientTestHistoryEntity>> grouped = list.stream()
                            .collect(Collectors.groupingBy(h -> h.getPatientId() + "|" + h.getTestName() + "|" + h.getTestDate()));
                    return Flux.fromIterable(grouped.entrySet().stream()
                            .filter(e -> e.getValue().size() > 1)
                            .map(e -> Map.of("key", e.getKey(), "count", e.getValue().size(), "examples", e.getValue().subList(0, Math.min(5, e.getValue().size()))))
                            .collect(Collectors.toList()));
                });
    }

    // Coverage analysis: percent of patients with at least one test
    public Mono<Map<String, Object>> coverageAnalysis() {
        Mono<Long> totalPatients = patientRepository.count();
        Mono<Long> patientsWithAtLeastOneTest = historyRepository.findAll()
                .map(PatientTestHistoryEntity::getPatientId)
                .distinct()
                .count();
        return Mono.zip(totalPatients, patientsWithAtLeastOneTest)
                .map(t -> {
                    long total = t.getT1();
                    long withTests = t.getT2();
                    double percent = total == 0 ? 0.0 : (withTests * 100.0 / total);
                    return Map.of("totalPatients", total, "patientsWithAtLeastOneTest", withTests, "percent", percent);
                });
    }
}