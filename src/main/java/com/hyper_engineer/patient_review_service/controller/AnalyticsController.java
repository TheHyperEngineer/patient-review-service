package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.AnalyticsService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final AnalyticsService svc;

    public AnalyticsController(AnalyticsService svc) {
        this.svc = svc;
    }

    @PostMapping("/feature-table")
    public Flux<Map<String, Object>> featureTable(@RequestBody Map<String, Object> payload) {
        return svc.buildFeatureTable(payload);
    }

    @PostMapping("/survival-inputs")
    public Mono<Map<String, Object>> survivalInputs(@RequestBody Map<String, Object> payload) {
        return svc.prepareSurvivalInputs(payload);
    }

    @PostMapping("/cluster")
    public Mono<Map<String, Object>> cluster(@RequestBody Map<String, Object> payload) {
        return svc.clusterPatients(payload);
    }

    @PostMapping("/predict-missed-test")
    public Flux<Map<String, Object>> predictMissed(@RequestBody Map<String, Object> payload) {
        return svc.predictMissedTest(payload);
    }

    @PostMapping("/export-csv")
    public Mono<Map<String, Object>> exportCsv(@RequestBody Map<String, Object> payload) {
        return svc.exportCsvForCohort(payload);
    }
}