package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.service.PatientQueryService;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/patients")
public class PatientQueryController {

    private final PatientQueryService svc;

    public PatientQueryController(PatientQueryService svc) {
        this.svc = svc;
    }

    @GetMapping("/{id}/tests/count")
    public Mono<Long> countTests(@PathVariable("id") UUID id) {
        return svc.countTestsForPatient(id);
    }

    @GetMapping("/{id}/tests")
    public Flux<PatientTestHistoryEntity> testsForPatient(@PathVariable("id") UUID id) {
        return svc.listTestsForPatient(id);
    }

    @GetMapping("/{id}/profile")
    public Mono<Map<String, Object>> patientProfile(@PathVariable("id") UUID id) {
        return svc.getPatientDiseaseAndHistory(id);
    }

    @GetMapping("/no-tests-since")
    public Flux<PatientEntity> patientsNoTestsSince(
            @RequestParam("since") @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant since) {
        return svc.patientsWithNoTestsSince(since);
    }

    @GetMapping("/{id}/most-recent-test")
    public Mono<Map<String, Object>> mostRecent(@PathVariable("id") UUID id) {
        return svc.mostRecentTestForPatient(id);
    }

    @GetMapping("/overdue-for-test")
    public Flux<Map<String, Object>> overdueForTest(
            @RequestParam("testName") String testName,
            @RequestParam(value = "asOf", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant asOf) {
        Instant now = asOf == null ? Instant.now() : asOf;
        return svc.patientsOverdueForTest(testName, now);
    }

    @GetMapping("/by-disease-count")
    public Mono<Map<String, Object>> byDiseaseCount() {
        return svc.patientsByDiseaseCount().map(m -> Map.of("singleDisease", m.get("singleDisease"), "multiDisease", m.get("multiDisease")));
    }

    @GetMapping("/disease-test-mix")
    public Flux<PatientEntity> diseaseTestMix(@RequestParam("disease") String disease,
                                              @RequestParam("tests") List<String> tests) {
        return svc.patientsWithDiseaseTestMix(disease, tests);
    }

    @GetMapping("/coverage")
    public Mono<Map<String, Object>> coverage() {
        return svc.coverageAnalysis();
    }
}