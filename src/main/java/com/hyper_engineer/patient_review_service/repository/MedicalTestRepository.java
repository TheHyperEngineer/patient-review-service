package com.hyper_engineer.patient_review_service.repository;

import com.hyper_engineer.patient_review_service.entity.MedicalTestEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface MedicalTestRepository extends ReactiveCrudRepository<MedicalTestEntity, String> {
}
