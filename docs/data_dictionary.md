# Data dictionary

_Generated from the real Delta schemas by `tools/gen_data_dictionary.py`. Source field meanings follow the Synthea CSV format. Bronze tables hold the source columns as strings plus `_source_file`, `_ingestion_ts`, `_batch_id`._

## Silver

### silver/organizations  (277 rows)

| column | type |
|---|---|
| `record_key` | string |
| `id` | string |
| `name` | string |
| `address` | string |
| `city` | string |
| `state` | string |
| `zip` | string |
| `lat` | double |
| `lon` | double |
| `phone` | string |
| `revenue` | double |
| `utilization` | int32 |
| `npi` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/providers  (324 rows)

| column | type |
|---|---|
| `record_key` | string |
| `id` | string |
| `organization` | string |
| `name` | string |
| `gender` | string |
| `speciality` | string |
| `address` | string |
| `city` | string |
| `state` | string |
| `zip` | string |
| `lat` | double |
| `lon` | double |
| `encounters` | int32 |
| `procedures` | int32 |
| `npi` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/patients  (127 rows)

| column | type |
|---|---|
| `record_key` | string |
| `id` | string |
| `birthdate` | date32[day] |
| `deathdate` | date32[day] |
| `marital` | string |
| `race` | string |
| `ethnicity` | string |
| `gender` | string |
| `city` | string |
| `state` | string |
| `county` | string |
| `fips` | string |
| `zip` | string |
| `lat` | double |
| `lon` | double |
| `healthcare_expenses` | double |
| `healthcare_coverage` | double |
| `income` | double |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/encounters  (6,550 rows)

| column | type |
|---|---|
| `record_key` | string |
| `id` | string |
| `start` | timestamp[us, tz=UTC] |
| `stop` | timestamp[us, tz=UTC] |
| `patient` | string |
| `organization` | string |
| `provider` | string |
| `payer` | string |
| `encounterclass` | string |
| `code` | string |
| `description` | string |
| `base_encounter_cost` | double |
| `total_claim_cost` | double |
| `payer_coverage` | double |
| `reasoncode` | string |
| `reasondescription` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/conditions  (3,769 rows)

| column | type |
|---|---|
| `record_key` | string |
| `start` | date32[day] |
| `stop` | date32[day] |
| `patient` | string |
| `encounter` | string |
| `system` | string |
| `code` | string |
| `description` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/observations  (61,446 rows)

| column | type |
|---|---|
| `record_key` | string |
| `date` | timestamp[us, tz=UTC] |
| `patient` | string |
| `encounter` | string |
| `category` | string |
| `code` | string |
| `description` | string |
| `value` | string |
| `units` | string |
| `type` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/medications  (3,614 rows)

| column | type |
|---|---|
| `record_key` | string |
| `start` | timestamp[us, tz=UTC] |
| `stop` | timestamp[us, tz=UTC] |
| `patient` | string |
| `payer` | string |
| `encounter` | string |
| `code` | string |
| `description` | string |
| `base_cost` | double |
| `payer_coverage` | double |
| `dispenses` | int32 |
| `totalcost` | double |
| `reasoncode` | string |
| `reasondescription` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

### silver/procedures  (16,901 rows)

| column | type |
|---|---|
| `record_key` | string |
| `start` | timestamp[us, tz=UTC] |
| `stop` | timestamp[us, tz=UTC] |
| `patient` | string |
| `encounter` | string |
| `system` | string |
| `code` | string |
| `description` | string |
| `base_cost` | double |
| `reasoncode` | string |
| `reasondescription` | string |
| `_source_file` | string |
| `_batch_id` | string |
| `_ingestion_ts` | timestamp[us, tz=UTC] |
| `_silver_ts` | timestamp[us, tz=UTC] |

## Gold

### gold/dim_patient  (127 rows)

| column | type |
|---|---|
| `patient_id` | string |
| `gender` | string |
| `race` | string |
| `ethnicity` | string |
| `marital` | string |
| `birthdate` | date32[day] |
| `deathdate` | date32[day] |
| `is_deceased` | bool |
| `age` | int32 |
| `city` | string |
| `state` | string |
| `county` | string |
| `zip` | string |
| `income` | double |
| `healthcare_expenses` | double |
| `healthcare_coverage` | double |
| `age_group` | string |

### gold/dim_provider  (324 rows)

| column | type |
|---|---|
| `provider_id` | string |
| `provider_name` | string |
| `speciality` | string |
| `provider_gender` | string |
| `organization_id` | string |
| `organization_name` | string |
| `city` | string |
| `state` | string |

### gold/fact_encounter  (6,550 rows)

| column | type |
|---|---|
| `encounter_id` | string |
| `patient_id` | string |
| `provider_id` | string |
| `organization_id` | string |
| `encounter_class` | string |
| `encounter_code` | string |
| `description` | string |
| `start_ts` | timestamp[us, tz=UTC] |
| `stop_ts` | timestamp[us, tz=UTC] |
| `encounter_date` | date32[day] |
| `year_month` | string |
| `duration_minutes` | double |
| `base_encounter_cost` | double |
| `total_claim_cost` | double |
| `payer_coverage` | double |
| `patient_cost` | double |
| `reason_code` | string |
| `reason_description` | string |

### gold/fact_observation  (61,446 rows)

| column | type |
|---|---|
| `observation_id` | string |
| `patient_id` | string |
| `encounter_id` | string |
| `observed_at` | timestamp[us, tz=UTC] |
| `category` | string |
| `code` | string |
| `description` | string |
| `value_raw` | string |
| `value_numeric` | double |
| `units` | string |
| `type` | string |

### gold/fact_medication  (3,614 rows)

| column | type |
|---|---|
| `medication_id` | string |
| `patient_id` | string |
| `encounter_id` | string |
| `start_ts` | timestamp[us, tz=UTC] |
| `stop_ts` | timestamp[us, tz=UTC] |
| `is_active` | bool |
| `code` | string |
| `description` | string |
| `base_cost` | double |
| `payer_coverage` | double |
| `dispenses` | int32 |
| `totalcost` | double |
| `reason_code` | string |
| `reason_description` | string |

### gold/healthcare_kpis  (1,154 rows)

| column | type |
|---|---|
| `year_month` | string |
| `encounter_class` | string |
| `encounter_count` | int64 |
| `distinct_patients` | int64 |
| `total_claim_cost` | double |
| `avg_duration_minutes` | double |
