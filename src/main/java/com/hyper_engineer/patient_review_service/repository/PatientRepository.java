package com.hyper_engineer.patient_review_service.repository;

import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface PatientRepository extends ReactiveCrudRepository<PatientEntity, UUID> {
}
