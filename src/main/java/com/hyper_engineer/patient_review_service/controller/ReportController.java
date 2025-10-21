package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.ReportService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/report")
public class ReportController {

    private final ReportService svc;

    public ReportController(ReportService svc) {
        this.svc = svc;
    }

    @GetMapping("/kpis")
    public Mono<Map<String, Object>> kpis(@RequestParam(value = "asOf", required = false) Instant asOf) {
        Instant now = asOf == null ? Instant.now() : asOf;
        return svc.computeKpis(now);
    }
}