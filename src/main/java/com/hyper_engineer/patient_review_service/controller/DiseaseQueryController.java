package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import com.hyper_engineer.patient_review_service.service.DiseaseQueryService;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/diseases")
public class DiseaseQueryController {

    private final DiseaseQueryService svc;

    public DiseaseQueryController(DiseaseQueryService svc) {
        this.svc = svc;
    }

    @GetMapping("/{disease}/patients")
    public Flux<PatientEntity> patientsForDisease(@PathVariable("disease") String disease) {
        return svc.patientsWithDisease(disease);
    }

    @GetMapping("/distribution")
    public Mono<List<Map<String, Object>>> distribution() {
        return svc.diseaseDistribution();
    }

    @GetMapping("/{disease}/compliance")
    public Mono<Map<String, Object>> compliance(@PathVariable("disease") String disease,
                                                @RequestParam(value = "asOf", required = false) Instant asOf) {
        return svc.diseaseCompliance(disease, asOf);
    }

    @GetMapping("/comorbidity-patterns")
    public Mono<List<Map<String, Object>>> comorbidityPatterns() {
        return svc.comorbidityPatterns();
    }

    @GetMapping("/rank-by-count")
    public Flux<Map<String, Object>> rankByCount() {
        return svc.rankDiseasesByPatientCount();
    }
}