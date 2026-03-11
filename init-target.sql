CREATE DATABASE IF NOT EXISTS targetdb;
USE targetdb;

CREATE TABLE IF NOT EXISTS cdc_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    source_db VARCHAR(50),
    seq_number INT NOT NULL,
    operation VARCHAR(10),
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_seq_number (seq_number)
);
