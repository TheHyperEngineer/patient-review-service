package com.hyper_engineer.patient_review_service.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PatientDisease {
    private Long id; // Auto-generated ID is simpler than a composite key
    private UUID patientId;
    private String disease;
}
