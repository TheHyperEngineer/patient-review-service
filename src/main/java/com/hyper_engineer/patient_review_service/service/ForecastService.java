package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;

@Service
public class ForecastService {

    private final PatientTestHistoryRepository historyRepository;

    public ForecastService(PatientTestHistoryRepository historyRepository) {
        this.historyRepository = historyRepository;
    }

    // Simple growth forecast, payload: { testName: string, horizonMonths: int, method: "linear" }
    public Mono<Map<String, Object>> forecastCapacity(Map<String, Object> payload) {
        String testName = (String) payload.get("testName");
        int horizon = ((Number) payload.getOrDefault("horizonMonths", 6)).intValue();
        String method = (String) payload.getOrDefault("method", "linear");

        if (testName == null) return Mono.error(new IllegalArgumentException("testName required"));

        // build simple monthly counts for last 6 months and project forward with average growth
        Instant cutoff = ZonedDateTime.now(ZoneOffset.UTC).minusMonths(6).toInstant();

        return historyRepository.findAll()
                .filter(h -> testName.equals(h.getTestName()) && h.getTestDate() != null && !h.getTestDate().isBefore(cutoff))
                .collectList()
                .map(list -> {
                    Map<YearMonth, Long> counts = new TreeMap<>();
                    for (PatientTestHistoryEntity h : list) {
                        YearMonth ym = YearMonth.from(ZonedDateTime.ofInstant(h.getTestDate(), ZoneOffset.UTC));
                        counts.put(ym, counts.getOrDefault(ym, 0L) + 1L);
                    }
                    // compute avg
                    double avg = counts.values().stream().mapToLong(Long::longValue).average().orElse(0.0);
                    // create forecast months from next month
                    YearMonth last = counts.isEmpty() ? YearMonth.from(ZonedDateTime.now(ZoneOffset.UTC)) : counts.keySet().stream().max(Comparator.naturalOrder()).get();
                    List<Map<String, Object>> forecast = new ArrayList<>();
                    YearMonth cur = last.plusMonths(1);
                    for (int i = 0; i < horizon; i++) {
                        long projected = Math.round(avg); // naive
                        Map<String, Object> m = new HashMap<>();
                        m.put("yearMonth", cur.toString());
                        m.put("projected", projected);
                        forecast.add(m);
                        cur = cur.plusMonths(1);
                    }
                    Map<String, Object> out = new HashMap<>();
                    out.put("testName", testName);
                    out.put("horizonMonths", horizon);
                    out.put("method", method);
                    out.put("monthlyForecast", forecast);
                    return out;
                });
    }
}