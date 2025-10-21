package com.hyper_engineer.patient_review_service.repository;

import com.hyper_engineer.patient_review_service.entity.PatientDiseaseEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface PatientDiseaseRepository extends ReactiveCrudRepository<PatientDiseaseEntity, UUID> {
}
