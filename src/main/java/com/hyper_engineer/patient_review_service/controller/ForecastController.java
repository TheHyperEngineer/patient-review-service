package com.hyper_engineer.patient_review_service.controller;

import com.hyper_engineer.patient_review_service.service.ForecastService;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("/api/forecast")
public class ForecastController {

    private final ForecastService svc;

    public ForecastController(ForecastService svc) {
        this.svc = svc;
    }

    @PostMapping("/capacity")
    public Mono<Map<String, Object>> capacity(@RequestBody Map<String, Object> payload) {
        return svc.forecastCapacity(payload);
    }
}