package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.MedicalTestRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.*;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class TestQueryService {

    private final PatientTestHistoryRepository historyRepository;
    private final MedicalTestRepository medicalTestRepository;

    public TestQueryService(PatientTestHistoryRepository historyRepository,
                            MedicalTestRepository medicalTestRepository) {
        this.historyRepository = historyRepository;
        this.medicalTestRepository = medicalTestRepository;
    }

    // For a specific test, list all patients who ever received it and count occurrences per patient
    public Flux<Map<String, Object>> patientsReceivingTest(String testName) {
        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .groupBy(PatientTestHistoryEntity::getPatientId)
                .flatMap(group -> group.count().map(cnt -> {
                    Map<String, Object> m = new HashMap<>();
                    m.put("patientId", group.key());
                    m.put("count", cnt);
                    return m;
                }));
    }

    // Compute test utilization monthly between two instants (returns map monthString->count)
    public Mono<Map<String, Long>> utilizationOverTime(String testName, Instant start, Instant end) {
        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .filter(h -> h.getTestDate() != null && !h.getTestDate().isBefore(start) && !h.getTestDate().isAfter(end))
                .collectList()
                .map(list -> {
                    Map<String, Long> counts = new LinkedHashMap<>();
                    // Determine YearMonth bounds
                    LocalDate startDate = LocalDate.ofInstant(start, ZoneOffset.UTC).withDayOfMonth(1);
                    LocalDate endDate = LocalDate.ofInstant(end, ZoneOffset.UTC).withDayOfMonth(1);
                    YearMonth s = YearMonth.from(startDate);
                    YearMonth e = YearMonth.from(endDate);

                    // initialize map with zeroes between start and end
                    YearMonth cursor = s;
                    while (!cursor.isAfter(e)) {
                        counts.put(cursor.toString(), 0L);
                        cursor = cursor.plusMonths(1);
                    }

                    // tally
                    for (PatientTestHistoryEntity h : list) {
                        YearMonth ym = YearMonth.from(LocalDate.ofInstant(h.getTestDate(), ZoneOffset.UTC));
                        String key = ym.toString();
                        counts.put(key, counts.getOrDefault(key, 0L) + 1L);
                    }
                    return counts;
                });
    }

    // Compute intervals between repeat tests for a test type (per patient)
    public Flux<Map<String, Object>> intervalsBetweenTests(String testName) {
        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .collectList()
                .flatMapMany(list -> {
                    Map<UUID, List<Instant>> grouped = new HashMap<>();
                    for (PatientTestHistoryEntity h : list) {
                        grouped.computeIfAbsent(h.getPatientId(), k -> new ArrayList<>())
                                .add(h.getTestDate());
                    }
                    List<Map<String, Object>> results = new ArrayList<>();
                    for (Map.Entry<UUID, List<Instant>> e : grouped.entrySet()) {
                        List<Instant> instants = e.getValue().stream().filter(Objects::nonNull).sorted().collect(Collectors.toList());
                        List<Long> diffsDays = new ArrayList<>();
                        for (int i = 1; i < instants.size(); i++) {
                            long days = Duration.between(instants.get(i - 1), instants.get(i)).toDays();
                            diffsDays.add(days);
                        }
                        if (!diffsDays.isEmpty()) {
                            double mean = diffsDays.stream().mapToLong(Long::longValue).average().orElse(0.0);
                            List<Long> sorted = diffsDays.stream().sorted().collect(Collectors.toList());
                            long median = sorted.get(sorted.size() / 2);
                            Map<String, Object> m = new HashMap<>();
                            m.put("patientId", e.getKey());
                            m.put("countIntervals", diffsDays.size());
                            m.put("medianDays", median);
                            m.put("meanDays", mean);
                            results.add(m);
                        }
                    }
                    return Flux.fromIterable(results);
                });
    }

    // Identify tests with low usage relative to recommended frequency
    public Flux<Map<String, Object>> testsLowUsage(Instant asOf) {
        Instant now = asOf == null ? Instant.now() : asOf;
        return medicalTestRepository.findAll()
                .flatMap(test -> historyRepository.findAll()
                        .filter(h -> test.getTestName().equals(h.getTestName()))
                        .collectList()
                        .map(list -> {
                            long distinctPatients = list.stream().map(PatientTestHistoryEntity::getPatientId).distinct().count();
                            Map<String, Object> m = new HashMap<>();
                            m.put("testName", test.getTestName());
                            m.put("recommendedMonths", test.getRecommendedFrequencyMonths());
                            m.put("distinctPatientsTested", distinctPatients);
                            return m;
                        }));
    }

    // Find patients who received tests unusually frequently (threshold in days)
    public Flux<Map<String, Object>> unusuallyFrequentTests(String testName, long thresholdDays) {
        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()))
                .collectList()
                .flatMapMany(list -> {
                    Map<UUID, List<Instant>> grouped = new HashMap<>();
                    for (PatientTestHistoryEntity h : list)
                        grouped.computeIfAbsent(h.getPatientId(), k -> new ArrayList<>()).add(h.getTestDate());
                    List<Map<String, Object>> out = new ArrayList<>();
                    for (Map.Entry<UUID, List<Instant>> e : grouped.entrySet()) {
                        List<Instant> instants = e.getValue().stream().filter(Objects::nonNull).sorted().collect(Collectors.toList());
                        for (int i = 1; i < instants.size(); i++) {
                            long days = Duration.between(instants.get(i - 1), instants.get(i)).toDays();
                            if (days < thresholdDays) {
                                Map<String, Object> m = new HashMap<>();
                                m.put("patientId", e.getKey());
                                m.put("daysBetween", days);
                                out.add(m);
                                break;
                            }
                        }
                    }
                    return Flux.fromIterable(out);
                });
    }
}