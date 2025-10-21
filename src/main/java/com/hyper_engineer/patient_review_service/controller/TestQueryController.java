package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.TestQueryService;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/tests")
public class TestQueryController {

    private final TestQueryService svc;

    public TestQueryController(TestQueryService svc) {
        this.svc = svc;
    }

    @GetMapping("/{testName}/patients")
    public Flux<Map<String, Object>> patientsForTest(@PathVariable("testName") String testName) {
        return svc.patientsReceivingTest(testName);
    }

    @GetMapping("/{testName}/utilization")
    public Mono<Map<String, Long>> utilization(@PathVariable("testName") String testName,
                                               @RequestParam("start") Instant start,
                                               @RequestParam("end") Instant end) {
        return svc.utilizationOverTime(testName, start, end);
    }

    @GetMapping("/{testName}/intervals")
    public Flux<Map<String, Object>> intervals(@PathVariable("testName") String testName) {
        return svc.intervalsBetweenTests(testName);
    }

    @GetMapping("/{testName}/unusually-frequent")
    public Flux<Map<String, Object>> unusuallyFrequent(@PathVariable("testName") String testName,
                                                       @RequestParam(value = "thresholdDays", defaultValue = "30") long thresholdDays) {
        return svc.unusuallyFrequentTests(testName, thresholdDays);
    }

    @GetMapping("/low-usage")
    public Flux<Map<String, Object>> lowUsage(@RequestParam(value = "asOf", required = false) Instant asOf) {
        return svc.testsLowUsage(asOf);
    }
}