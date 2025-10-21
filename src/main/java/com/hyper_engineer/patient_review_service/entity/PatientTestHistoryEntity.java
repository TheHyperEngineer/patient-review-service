package com.hyper_engineer.patient_review_service.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Table("patient_test_history")
public class PatientTestHistoryEntity {
    @Id
    private Long id;
    private UUID patientId;
    private String testName;
    private Instant testDate;
}