package com.hyper_engineer.patient_review_service.service;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

@Service
public class ReportService {

    private final PatientRepository patientRepository;
    private final PatientTestHistoryRepository historyRepository;

    public ReportService(PatientRepository patientRepository,
                         PatientTestHistoryRepository historyRepository) {
        this.patientRepository = patientRepository;
        this.historyRepository = historyRepository;
    }

    // Compute basic KPIs: tests per patient per year, percent meeting a generic "bundle" (e.g., patients with >=1 test)
    public Mono<Map<String, Object>> computeKpis(Instant asOf) {
        Mono<Long> totalPatients = patientRepository.count();
        Mono<Long> totalTests = historyRepository.count();
        Mono<Long> patientsWithTest = historyRepository.findAll().map(PatientTestHistoryEntity::getPatientId).distinct().count();

        return Mono.zip(totalPatients, totalTests, patientsWithTest).map(t -> {
            long total = t.getT1();
            long tests = t.getT2();
            long withTests = t.getT3();
            double testsPerPatientPerYear = total == 0 ? 0.0 : (tests * 1.0 / Math.max(1, total)); // crude per-year metric
            double percentMeetingBundle = total == 0 ? 0.0 : (withTests * 100.0 / total);
            return Map.<String, Object>of(
                    "testsPerPatientPerYear", testsPerPatientPerYear,
                    "percentMeetingBundle", percentMeetingBundle,
                    "asOf", asOf
            );
        });
    }
}