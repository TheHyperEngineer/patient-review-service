package com.hyper_engineer.patient_review_service.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Table("medical_tests")
public class MedicalTestEntity {
    @Id
    private String testName;
    private int recommendedFrequencyMonths;
}