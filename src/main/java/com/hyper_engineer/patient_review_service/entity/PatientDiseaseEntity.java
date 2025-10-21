package com.hyper_engineer.patient_review_service.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Table("patient_diseases")
public class PatientDiseaseEntity {
    @Id
    private Long id; // Auto-generated ID is simpler than a composite key
    private UUID patientId;
    private String disease;
}