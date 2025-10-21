package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.ExportService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("/api/export")
public class ExportController {

    private final ExportService svc;

    public ExportController(ExportService svc) {
        this.svc = svc;
    }

    @PostMapping("/patients")
    public Mono<Map<String, Object>> exportPatients(@RequestBody Map<String, Object> payload) {
        return svc.exportPatientList(payload);
    }
}