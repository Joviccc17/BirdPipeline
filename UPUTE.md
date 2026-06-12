# BirdPipeline

Data processing pipeline for bird observation and taxonomy data.

## Prerequisites
- Docker Desktop
- Python 3.11+
- Git

## Setup

### 1. Clone and install
```bash
git clone https://github.com/YOUR_USERNAME/BirdPipeline.git
cd BirdPipeline
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
pip install -e .
```

### 2. Start Docker services
```bash
docker compose up -d
```
Wait ~15 seconds for services to start.

### 3. Add audio files
Place .mp3 or .wav bird recordings (under 1MB each) in the `audio_files/` directory.

### 4. Seed Kafka with observations
```bash
python -m birdpipeline.kafka_produce
```

### 5. Run the pipeline
```bash
snakemake --cores 1
```

### Optional: fuzzy filter by species name
```bash
snakemake --cores 1 --config species_query="duck"
```

### Optional: force re-run from scratch
```bash
Remove-Item -Recurse -Force results\markers  # Windows
rm -rf results/markers                        # Linux/Mac
snakemake --cores 1
```

## Services
| Service | URL | Credentials |
|---|---|---|
| MongoDB | localhost:27017 | — |
| Mongo Express | http://localhost:8081 | admin / pass |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Kafka | localhost:9092 | — |

## Pipeline steps
1. `collect_taxonomy` — fetch bird species from aves.regoch.net → MongoDB
2. `upload_audio` — upload audio files to MinIO, metadata to MongoDB
3. `classify_audio` — classify each audio file via API, log to MinIO, results to MongoDB
4. `consume_observations` — read Kafka observations → MongoDB (flexible schema)
5. `generate_report` — generate results/report.csv with species statistics