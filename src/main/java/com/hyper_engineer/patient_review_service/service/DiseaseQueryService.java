package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.MedicalTestEntity;
import com.hyper_engineer.patient_review_service.entity.PatientDiseaseEntity;
import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.MedicalTestRepository;
import com.hyper_engineer.patient_review_service.repository.PatientDiseaseRepository;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class DiseaseQueryService {

    private final PatientDiseaseRepository diseaseRepository;
    private final PatientRepository patientRepository;
    private final PatientTestHistoryRepository historyRepository;
    private final MedicalTestRepository medicalTestRepository;

    public DiseaseQueryService(PatientDiseaseRepository diseaseRepository,
                               PatientRepository patientRepository,
                               PatientTestHistoryRepository historyRepository,
                               MedicalTestRepository medicalTestRepository) {
        this.diseaseRepository = diseaseRepository;
        this.patientRepository = patientRepository;
        this.historyRepository = historyRepository;
        this.medicalTestRepository = medicalTestRepository;
    }

    // List all patients diagnosed with a given disease
    public Flux<PatientEntity> patientsWithDisease(String diseaseName) {
        return diseaseRepository.findAll()
                .filter(d -> diseaseName.equalsIgnoreCase(d.getDisease()))
                .map(PatientDiseaseEntity::getPatientId)
                .distinct()
                .flatMap(patientRepository::findById);
    }

    // Compute distribution of diseases across patient population (counts & percentages)
    public Mono<List<Map<String, Object>>> diseaseDistribution() {
        return Mono.zip(
                diseaseRepository.findAll().collectList(),
                patientRepository.count()
        ).map(tuple -> {
            List<PatientDiseaseEntity> list = tuple.getT1();
            long totalPatients = tuple.getT2();

            // Map disease -> distinct patient IDs
            Map<String, Set<UUID>> diseaseToPatientSet = new HashMap<>();
            for (PatientDiseaseEntity pd : list) {
                diseaseToPatientSet.computeIfAbsent(pd.getDisease(), k -> new HashSet<>()).add(pd.getPatientId());
            }

            List<Map<String, Object>> results = diseaseToPatientSet.entrySet().stream()
                    .map(e -> {
                        Map<String, Object> m = new HashMap<>();
                        m.put("disease", e.getKey());
                        int count = e.getValue().size();
                        m.put("count", count);
                        double pct = totalPatients == 0 ? 0.0 : (count * 100.0 / totalPatients);
                        m.put("percentage", pct);
                        return m;
                    })
                    .sorted((a, b) -> Long.compare(((Number) b.get("count")).longValue(), ((Number) a.get("count")).longValue()))
                    .collect(Collectors.toList());

            return results;
        });
    }

    // For a disease, list recommended tests and check current compliance rates
    public Mono<Map<String, Object>> diseaseCompliance(String diseaseName, Instant asOf) {
        // Business mapping disease -> required tests (example mapping)
        Map<String, List<String>> diseaseTestMap = Map.of(
                "Type 2 Diabetes", List.of("HbA1c", "Lipid Panel", "Urine Albumin/Creatinine Ratio"),
                "Hypertension", List.of("Blood Pressure", "Lipid Panel"),
                "Hyperlipidemia", List.of("Lipid Panel")
        );
        List<String> required = diseaseTestMap.getOrDefault(diseaseName, Collections.emptyList());
        Instant now = asOf == null ? Instant.now() : asOf;

        return patientsWithDisease(diseaseName)
                .collectList()
                .flatMap(pList -> {
                    int total = pList.size();
                    Map<String, Object> out = new HashMap<>();
                    out.put("disease", diseaseName);
                    out.put("requiredTests", required);
                    out.put("totalPatients", total);

                    if (total == 0 || required.isEmpty()) {
                        out.put("compliance", Collections.emptyMap());
                        return Mono.just(out);
                    }

                    // Build freq map from medical tests
                    return medicalTestRepository.findAll().collectList().flatMap(mList -> {
                        Map<String, Integer> freqMap = mList.stream()
                                .collect(Collectors.toMap(MedicalTestEntity::getTestName, MedicalTestEntity::getRecommendedFrequencyMonths, (a, b) -> a));

                        Map<String, Double> compliance = new HashMap<>();

                        // for each required test compute percent compliant
                        return Flux.fromIterable(required)
                                .flatMap(test -> Flux.fromIterable(pList)
                                        .flatMap(p -> historyRepository.findAll()
                                                .filter(h -> h.getPatientId().equals(p.getId()) && test.equals(h.getTestName()))
                                                .map(PatientTestHistoryEntity::getTestDate)
                                                .filter(Objects::nonNull)
                                                .reduce((a, b) -> a.isAfter(b) ? a : b)
                                                .defaultIfEmpty(null)
                                                .map(last -> {
                                                    if (last == null) return 0L;
                                                    int freqMonths = freqMap.getOrDefault(test, 12);
                                                    ZonedDateTime due = ZonedDateTime.ofInstant(last, ZoneOffset.UTC).plusMonths(freqMonths);
                                                    return due.toInstant().isAfter(now) || due.toInstant().equals(now) ? 1L : 0L;
                                                })
                                        )
                                        .reduce(0L, Long::sum)
                                        .map(passed -> {
                                            double pct = total == 0 ? 0.0 : (passed * 100.0 / total);
                                            Map<String, Object> r = new HashMap<>();
                                            r.put("test", test);
                                            r.put("passedCount", passed);
                                            r.put("percentage", pct);
                                            return r;
                                        })
                                )
                                .collectList()
                                .map(list -> {
                                    Map<String, Object> compMap = new HashMap<>();
                                    for (Object item : list) {
                                        @SuppressWarnings("unchecked")
                                        Map<String, Object> m = (Map<String, Object>) item;
                                        compMap.put((String) m.get("test"), m);
                                    }
                                    out.put("compliance", compMap);
                                    return out;
                                });
                    });
                });
    }

    // Identify comorbidity patterns: which diseases co-occur and their frequencies
    public Mono<List<Map<String, Object>>> comorbidityPatterns() {
        return diseaseRepository.findAll()
                .collectList()
                .map(list -> {
                    Map<UUID, Set<String>> byPatient = new HashMap<>();
                    for (PatientDiseaseEntity pd : list) {
                        byPatient.computeIfAbsent(pd.getPatientId(), k -> new HashSet<>()).add(pd.getDisease());
                    }
                    Map<String, Long> pairCounts = new HashMap<>();
                    for (Set<String> ds : byPatient.values()) {
                        List<String> arr = new ArrayList<>(ds);
                        Collections.sort(arr);
                        for (int i = 0; i < arr.size(); i++) {
                            for (int j = i + 1; j < arr.size(); j++) {
                                String k = arr.get(i) + "||" + arr.get(j);
                                pairCounts.put(k, pairCounts.getOrDefault(k, 0L) + 1);
                            }
                        }
                    }
                    List<Map<String, Object>> out = pairCounts.entrySet().stream()
                            .map(e -> {
                                Map<String, Object> m = new HashMap<>();
                                m.put("pair", e.getKey());
                                m.put("count", e.getValue());
                                return m;
                            })
                            .sorted((a, b) -> Long.compare(((Number) b.get("count")).longValue(), ((Number) a.get("count")).longValue()))
                            .collect(Collectors.toList());
                    return out;
                });
    }

    // Rank diseases by number of patients
    public Flux<Map<String, Object>> rankDiseasesByPatientCount() {
        return diseaseRepository.findAll()
                .collectList()
                .flatMapMany(list -> {
                    Map<String, Set<UUID>> map = new HashMap<>();
                    for (PatientDiseaseEntity pd : list) {
                        map.computeIfAbsent(pd.getDisease(), k -> new HashSet<>()).add(pd.getPatientId());
                    }
                    List<Map<String, Object>> ranks = map.entrySet().stream()
                            .map(e -> {
                                Map<String, Object> m = new HashMap<>();
                                m.put("disease", e.getKey());
                                m.put("patientCount", e.getValue().size());
                                return m;
                            })
                            .sorted((a, b) -> Long.compare(((Number) b.get("patientCount")).longValue(), ((Number) a.get("patientCount")).longValue()))
                            .collect(Collectors.toList());
                    return Flux.fromIterable(ranks);
                });
    }
}