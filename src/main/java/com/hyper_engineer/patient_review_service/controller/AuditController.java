package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.AuditService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/audit")
public class AuditController {

    private final AuditService svc;

    public AuditController(AuditService svc) {
        this.svc = svc;
    }

    @GetMapping("/patient/{id}/trail")
    public Flux<Map<String, Object>> patientTrail(@PathVariable("id") UUID id) {
        return svc.patientAuditTrail(id);
    }
}