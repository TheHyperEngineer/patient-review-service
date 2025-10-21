package com.hyper_engineer.patient_review_service.config;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.info.Info;
import org.springframework.context.annotation.Configuration;

@OpenAPIDefinition(
        info = @Info(
                title = "My WebFlux API",
                version = "1.0",
                description = "Documentation for the My WebFlux Application API"
        )
)
@Configuration
public class OpenApiConfig {
}