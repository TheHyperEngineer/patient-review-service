package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.UtilService;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/util")
public class UtilController {

    private final UtilService svc;

    public UtilController(UtilService svc) {
        this.svc = svc;
    }

    @GetMapping("/overdue-alerts")
    public Flux<Map<String, Object>> overdueAlerts(@RequestParam(value = "asOf", required = false) Instant asOf) {
        Instant now = asOf == null ? Instant.now() : asOf;
        return svc.generateOverdueAlerts(now);
    }

    @PostMapping("/trend")
    public Flux<Map<String, Object>> trend(@RequestBody Map<String, Object> payload) {
        return svc.computeTrend(payload);
    }

    @PostMapping("/cohort-retention")
    public Flux<Map<String, Object>> cohortRetention(@RequestBody Map<String, Object> payload) {
        return svc.computeCohortRetention(payload);
    }

    @GetMapping("/time-to-first-test")
    public Flux<Map<String, Object>> timeToFirstTest(@RequestParam("disease") String disease,
                                                     @RequestParam("testName") String testName) {
        return svc.timeToFirstTest(disease, testName);
    }

    @GetMapping("/data-health")
    public Mono<Map<String, Object>> dataHealth(@RequestParam(value = "asOf", required = false) Instant asOf,
                                                @RequestParam(value = "sampleSize", required = false) Integer sampleSize) {
        Instant now = asOf == null ? Instant.now() : asOf;
        return svc.dataHealthReport(now, sampleSize == null ? 100 : sampleSize);
    }
}