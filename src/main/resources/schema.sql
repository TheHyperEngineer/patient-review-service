-- Drop tables if they exist to allow clean recreation
DROP TABLE IF EXISTS medical_tests;
DROP TABLE IF EXISTS patient_diseases;
DROP TABLE IF EXISTS patient_test_history;
DROP TABLE IF EXISTS patients;

-- Create table for medical tests
CREATE TABLE medical_tests (
    test_name VARCHAR(255) PRIMARY KEY,
    recommended_frequency_months INT NOT NULL
);

-- Create table for patients
CREATE TABLE patients (
    id UUID PRIMARY KEY,
    name VARCHAR(255) NOT NULL
);

-- Create table for patient test history
CREATE TABLE patient_test_history (
    id IDENTITY PRIMARY KEY,
    patient_id UUID NOT NULL,
    test_name VARCHAR(255) NOT NULL,
    test_date TIMESTAMP WITH TIME ZONE NOT NULL,
    FOREIGN KEY (patient_id) REFERENCES patients(id)
);

-- Create table for patient diseases
CREATE TABLE patient_diseases (
    id IDENTITY PRIMARY KEY,
    patient_id UUID NOT NULL,
    disease VARCHAR(255) NOT NULL,
    FOREIGN KEY (patient_id) REFERENCES patients(id)
);