# API Notes

## Taxonomy endpoint
- URL: https://aves.regoch.net/aves.json
- Format: JSON array, sve vrste odjednom (nije paginirano)
- Join key: `speciesKey` (GBIF numeric key, e.g. 2473325)
- Key fields: speciesKey, canonicalName, scientificName, family, order, species

## Classify endpoint
- URL: https://aves.regoch.net/api/classify
- Method: POST multipart/form-data
- Field name: `file` (binary audio)
- Max size: ~1MB (413 if exceeded)
- Response: { "results": [ { "scientific_name", "common_name", "confidence", "start_time", "end_time", "label" } ] }
- Join strategy: match `scientific_name` against taxonomy `canonicalName` via exact match, fallback to rapidfuzz

## Join key decision
- Primary key: `speciesKey` from taxonomy
- Link classify results to species via: exact match on `scientific_name` == `canonicalName`, fallback rapidfuzz threshold 80
- Positive classification: confidence >= 0.5
- Kafka observations keyed on `species_key` (int)