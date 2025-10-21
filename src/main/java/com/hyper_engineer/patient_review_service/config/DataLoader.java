package com.hyper_engineer.patient_review_service.config;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hyper_engineer.patient_review_service.entity.MedicalTestEntity;
import com.hyper_engineer.patient_review_service.entity.PatientDiseaseEntity;
import com.hyper_engineer.patient_review_service.entity.PatientEntity;
import com.hyper_engineer.patient_review_service.entity.PatientTestHistoryEntity;
import com.hyper_engineer.patient_review_service.repository.MedicalTestRepository;
import com.hyper_engineer.patient_review_service.repository.PatientDiseaseRepository;
import com.hyper_engineer.patient_review_service.repository.PatientRepository;
import com.hyper_engineer.patient_review_service.repository.PatientTestHistoryRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.io.Resource;
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.InputStream;
import java.time.Instant;
import java.util.*;

/**
 * Robust DataLoader that:
 * - Reads seed JSON files from classpath:data/
 * - Handles non-UUID keys by generating stable UUIDs
 * - Creates placeholder patients for history-only referenced IDs
 * - Uses R2dbcEntityTemplate.insert(...) to force INSERT semantics (avoids update-on-missing-row errors)
 * <p>
 * Drop-in replacement for the previous DataLoader.
 */
@Slf4j
@Component
public class DataLoader implements ApplicationRunner {

    private final ObjectMapper mapper = new ObjectMapper();
    private final MedicalTestRepository medicalTestRepository;
    private final PatientRepository patientRepository;
    private final PatientDiseaseRepository patientDiseaseRepository;
    private final PatientTestHistoryRepository patientTestHistoryRepository;
    private final R2dbcEntityTemplate r2dbcEntityTemplate;

    @Value("classpath:data/medical_tests.json")
    private Resource medicalTestsResource;

    @Value("classpath:data/patients_and_diseases.json")
    private Resource patientsAndDiseasesResource;

    @Value("classpath:data/patient_test_history.json")
    private Resource patientTestHistoryResource;

    public DataLoader(MedicalTestRepository medicalTestRepository,
                      PatientRepository patientRepository,
                      PatientDiseaseRepository patientDiseaseRepository,
                      PatientTestHistoryRepository patientTestHistoryRepository,
                      R2dbcEntityTemplate r2dbcEntityTemplate) {
        this.medicalTestRepository = medicalTestRepository;
        this.patientRepository = patientRepository;
        this.patientDiseaseRepository = patientDiseaseRepository;
        this.patientTestHistoryRepository = patientTestHistoryRepository;
        this.r2dbc_entityTemplateCheck(r2dbcEntityTemplate);
        this.r2dbcEntityTemplate = r2dbcEntityTemplate;
    }

    // small defensive check method to keep constructor body tidy
    private void r2dbc_entityTemplateCheck(R2dbcEntityTemplate template) {
        if (template == null) {
            throw new IllegalArgumentException("R2dbcEntityTemplate must not be null");
        }
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        log.info("Starting DataLoader");

        Map<String, Map<String, Integer>> medicalTests =
                readJson(medicalTestsResource, new TypeReference<>() {
                });

        Map<String, Map<String, Object>> patientsAndDiseases =
                readJson(patientsAndDiseasesResource, new TypeReference<>() {
                });

        Map<String, List<Map<String, String>>> patientTestHistory =
                readJson(patientTestHistoryResource, new TypeReference<>() {
                });

        // Map original string id -> resolved UUID (stable for invalid UUIDs)
        Map<String, UUID> idMap = new HashMap<>();

        // Prepare medical test entities
        List<MedicalTestEntity> medicalTestEntities = new ArrayList<>();
        if (medicalTests != null) {
            for (Map.Entry<String, Map<String, Integer>> e : medicalTests.entrySet()) {
                MedicalTestEntity mt = new MedicalTestEntity();
                mt.setTestName(e.getKey());
                Integer freq = e.getValue() != null ? e.getValue().get("recommended_frequency_months") : null;
                mt.setRecommendedFrequencyMonths(freq == null ? 0 : freq);
                medicalTestEntities.add(mt);
            }
        }

        // Prepare patient entities and diseases (handle bad UUID strings)
        List<PatientEntity> patientEntities = new ArrayList<>();
        List<PatientDiseaseEntity> patientDiseaseEntities = new ArrayList<>();

        if (patientsAndDiseases != null) {
            for (Map.Entry<String, Map<String, Object>> e : patientsAndDiseases.entrySet()) {
                String originalId = e.getKey();
                UUID resolved;
                try {
                    resolved = UUID.fromString(originalId);
                } catch (Exception ex) {
                    resolved = UUID.nameUUIDFromBytes(originalId.getBytes());
                    log.warn("Invalid UUID string in patients_and_diseases.json: '{}'. Generating stable UUID '{}'.", originalId, resolved);
                }
                idMap.put(originalId, resolved);

                Map<String, Object> v = e.getValue();
                String name = v != null && v.get("name") != null ? String.valueOf(v.get("name")) : ("Unknown - " + originalId);

                PatientEntity p = new PatientEntity();
                p.setId(resolved);
                p.setName(name);
                patientEntities.add(p);

                Object diseasesObj = v != null ? v.get("diseases") : null;
                if (diseasesObj instanceof List) {
                    @SuppressWarnings("unchecked")
                    List<Object> diseases = (List<Object>) diseasesObj;
                    for (Object d : diseases) {
                        PatientDiseaseEntity pd = new PatientDiseaseEntity();
                        pd.setPatientId(resolved);
                        pd.setDisease(String.valueOf(d));
                        patientDiseaseEntities.add(pd);
                    }
                }
            }
        }

        // Prepare patient test history entities; collect referenced-but-undeclared IDs
        List<PatientTestHistoryEntity> historyEntities = new ArrayList<>();
        Set<String> missingPatientIdsReferenced = new HashSet<>();

        if (patientTestHistory != null) {
            for (Map.Entry<String, List<Map<String, String>>> e : patientTestHistory.entrySet()) {
                String originalId = e.getKey();
                UUID resolved = idMap.get(originalId);
                if (resolved == null) {
                    try {
                        resolved = UUID.fromString(originalId);
                    } catch (Exception ex) {
                        resolved = UUID.nameUUIDFromBytes(originalId.getBytes());
                        log.warn("Invalid UUID string in patient_test_history.json: '{}'. Generating stable UUID '{}'.", originalId, resolved);
                    }
                    idMap.put(originalId, resolved);
                    missingPatientIdsReferenced.add(originalId);
                }

                List<Map<String, String>> entries = e.getValue();
                if (entries == null) continue;
                for (Map<String, String> item : entries) {
                    PatientTestHistoryEntity h = new PatientTestHistoryEntity();
                    h.setPatientId(resolved);
                    h.setTestName(item.get("test_name"));
                    String dt = item.get("test_date");
                    if (dt != null) {
                        try {
                            h.setTestDate(Instant.parse(dt));
                        } catch (Exception ex) {
                            log.warn("Invalid date string '{}' for patient history id '{}'; skipping test entry.", dt, originalId);
                            continue;
                        }
                    }
                    historyEntities.add(h);
                }
            }
        }

        // Create placeholders for referenced-but-not-declared patient IDs
        for (String missingOriginal : missingPatientIdsReferenced) {
            UUID resolved = idMap.get(missingOriginal);
            boolean exists = patientEntities.stream().anyMatch(p -> p.getId().equals(resolved));
            if (!exists) {
                PatientEntity placeholder = new PatientEntity();
                placeholder.setId(resolved);
                placeholder.setName("Unknown - referencedId:" + missingOriginal);
                log.info("Creating placeholder patient for referenced id '{}', resolved UUID '{}'", missingOriginal, resolved);
                patientEntities.add(placeholder);
            }
        }

        // Persist data with explicit INSERT semantics to avoid update-on-missing-row errors.
        // Respect FK ordering: histories -> diseases -> patients -> medical_tests for deletes,
        // and medical_tests -> patients -> diseases -> histories for inserts (so foreign keys exist).
        Mono<Void> clearAll =
                patientTestHistoryRepository.deleteAll()
                        .then(patientDiseaseRepository.deleteAll())
                        .then(patientRepository.deleteAll())
                        .then(medicalTestRepository.deleteAll())
                        .then();

        Flux<Void> insertMedicalTests = Flux.fromIterable(medicalTestEntities)
                .concatMap(mt -> r2dbcEntityTemplate.insert(MedicalTestEntity.class).using(mt).then())
                .onErrorContinue((err, obj) -> log.warn("Failed to insert medical test {}: {}", obj, err.getMessage()));

        Flux<Void> insertPatients = Flux.fromIterable(patientEntities)
                .concatMap(p -> r2dbcEntityTemplate.insert(PatientEntity.class).using(p).then())
                .onErrorContinue((err, obj) -> log.warn("Failed to insert patient {}: {}", obj, err.getMessage()));

        Flux<Void> insertDiseases = Flux.fromIterable(patientDiseaseEntities)
                .concatMap(pd -> r2dbcEntityTemplate.insert(PatientDiseaseEntity.class).using(pd).then())
                .onErrorContinue((err, obj) -> log.warn("Failed to insert patient disease {}: {}", obj, err.getMessage()));

        Flux<Void> insertHistories = Flux.fromIterable(historyEntities)
                .concatMap(h -> r2dbcEntityTemplate.insert(PatientTestHistoryEntity.class).using(h).then())
                .onErrorContinue((err, obj) -> log.warn("Failed to insert patient history {}: {}", obj, err.getMessage()));

        // Chain the seeding sequence
        Mono<Void> seedFlow = clearAll
                .thenMany(insertMedicalTests).then()
                .thenMany(insertPatients).then()
                .thenMany(insertDiseases).then()
                .thenMany(insertHistories).then();

        // Block to ensure the DB is seeded before the app finishes starting
        try {
            seedFlow.block();
        } catch (Exception ex) {
            log.error("Seeding flow failed", ex);
            throw ex;
        }

        log.info("DataLoader finished: saved {} medical tests, {} patients, {} patient_diseases, {} test history entries",
                medicalTestEntities.size(), patientEntities.size(), patientDiseaseEntities.size(), historyEntities.size());
    }

    private <T> T readJson(Resource resource, TypeReference<T> typeRef) throws Exception {
        if (resource == null) return null;
        try (InputStream is = resource.getInputStream()) {
            return mapper.readValue(is, typeRef);
        }
    }
}