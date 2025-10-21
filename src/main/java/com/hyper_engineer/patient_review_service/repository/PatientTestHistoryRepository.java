package com.hyper_engineer.patient_review_service.repository;

import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface PatientTestHistoryRepository extends ReactiveCrudRepository<PatientTestHistoryEntity, UUID> {
}
