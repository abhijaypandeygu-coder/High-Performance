# M01.06 Data Quality Reporting — Architecture

## Pipeline & Lineage

```mermaid
flowchart LR
    M0101["M01.01 Source Adapters"] --> M0102["M01.02 Schema Validation"]
    M0102 --> M0103["M01.03 Timestamp Normalization"]
    M0103 --> M0104["M01.04 Sequence Integrity"]
    M0104 --> M0105["M01.05 Event Normalization"]
    M0102 --> M0106["M01.06 Data Quality Reporting"]
    M0103 --> M0106
    M0104 --> M0106
    M0105 --> M0106
    M0106 --> Manifest["dataset_manifest.json + Reports"]
```

## Components
- `IngestionRunTracker`, `RecordCountAggregator`, `RejectionReportBuilder`
- `SequenceGapReportBuilder`, `DuplicateEventReportBuilder`, `TimestampAnomalyReportBuilder`
- `SourceCoverageAnalyzer`, `ConfigurationSnapshotManager` (SHA-256 + secret redaction)
- `DatasetManifestGenerator`, `DataQualityAssessmentEngine`, `ReportPersistenceManager`, `DataQualityCoordinator`
