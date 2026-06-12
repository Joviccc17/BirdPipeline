# BirdPipeline — Phased Implementation Plan

## Context

This is the **second project** for the course *"Pristup podacima iz programskog koda"* (Data Access from Program Code). The goal is a 4-step data pipeline that builds a dataset about birds and their observations from (a) audio recordings of bird calls and (b) external ornithological sources, using **MinIO** (Ishod 2 — unstructured/S3 storage) and **MongoDB** (Ishod 3 — non-relational DB) as the two mandatory storage providers, both run as **Docker containers**.

Grading is two learning outcomes worth 20 points each (40 total):
- **Ishod 2** — MinIO/S3: upload & uniquely identify audio files + link metadata in Mongo (10), then call the classify API, log to MinIO, store results in Mongo (10).
- **Ishod 3** — MongoDB: store de-duplicated taxonomy + linked classification results (10), consume Kafka observations with flexible schema (5), fuzzy-filtered + cleaned CSV report (5).

The intended outcome is a project that runs **end-to-end with a single Snakemake command** against local Docker infrastructure, demonstrably hitting all four rubric items.

### Scope decisions (confirmed with you)
- **Visualization bonus — DROPPED.**
- **GitHub Actions bonus — DROPPED.**
- **Snakemake orchestration — KEPT.** Your primary instructions require a single-command Snakemake entrypoint and ask for Snakemake concepts explained; the spec also needs it for the "maximum points" orchestration. *If you'd rather run plain standalone scripts with no Snakemake, Phase 7 can be deleted — the per-step scripts (Phases 2–6) already work standalone.*
- **Test data — self-seeded.** Plan includes a Kafka **producer/seed helper** and a `data/audio/` drop-folder. The producer is a demo utility, not graded code.

---

## Key findings about the live service (verified, 2026-06-11)

These were confirmed by inspecting `https://aves.regoch.net` directly and shape several design decisions:

1. **The backend is FastAPI.** Swagger UI is live at **`/docs`**; the machine-readable schema is at **`/openapi.json`**.
2. **The only documented API endpoint is `POST /api/classify`:**
   - Request: **`multipart/form-data`** with a single **binary field named `file`** (the audio file).
   - Success response (200): **schema is empty/undocumented** → the exact result fields (species identifier, confidence score) **must be captured by inspecting one real response at runtime**. Do not assume the shape.
3. **There is no JSON API for taxonomy.** The species table (columns: *Scientific Name, Canonical Name, Rank, Family, Order*, with Previous/Next paging) is rendered by a **client-side SPA**. The data endpoint it calls is **not in the public OpenAPI schema** and is not at obvious guesses (`/api/aves`, `/api/species`, `/api/taxonomy`, `/api/birds`, `/api/taxa` all return 404). → **The real taxonomy endpoint must be discovered via browser DevTools → Network tab** (Phase 1). Data is GBIF-derived, so records very likely carry a **GBIF numeric key** (`speciesKey`/`usageKey`/`taxonKey`) alongside the visible name columns — that key is the linchpin of the whole pipeline.

> ⚠️ **The single most painful-to-undo decision is the "taxonomic code" / join key** that links *taxonomy ↔ Kafka observations ↔ classification results*. Pin it down in Phase 1 **before** designing collections (Phase 2). Getting it wrong means re-keying every collection and rewriting the report join later.

---

## Architecture overview

**Stack:** Python 3.11+ (the existing `venv/`), Snakemake orchestrator, `pymongo`, `minio`, `confluent-kafka`, `requests`, `rapidfuzz`, `pandas`, `python-dotenv`.

**Mongo collections (database `birdpipeline`):**
| Collection | Purpose | Unique key / index | Rubric |
|---|---|---|---|
| `species` | Taxonomy foundation | unique index on the GBIF key (fallback: normalized `canonicalName`) | I3 min |
| `observations` | Kafka observations, **flexible schema** | none enforced; index on species code | I3 želj (5) |
| `audio_files` | One doc per uploaded audio: filename, location, MinIO bucket+object key | unique on `object_key` | I2 min |
| `classifications` | One doc per classify result: ref to `audio_files._id`, species code, confidence, MinIO log key | index on species code | I2 želj / I3 min link |

**MinIO buckets:** `bird-audio` (the audio objects, key = `uuid + ext`) and `classify-logs` (one JSON request/response log per call). Object key = the unique identifier; store it in Mongo so every file is retrievable.

**The join key (recommended strategy):** key `species` on the GBIF `speciesKey` **and** keep a `canonicalName_norm` (lowercased/trimmed). The producer emits `speciesKey` so observations join by exact key. Classifier output is mapped to a species by exact key if it returns one, else by **rapidfuzz** match on name. This makes fuzzy matching do double duty (linking + the required CSV filter).

**Config:** `config.yaml` (Snakemake-native) for tunables + `.env` for connection strings/secrets. Each step script reads config via a shared `config.py`; no hardcoded hosts.

### Concept primer — Snakemake (new to you)
- A **rule** produces **output** file(s) from **input** file(s) by running a `shell` command (or script).
- Snakemake builds a **DAG** and runs a rule **only if its outputs are missing or older than its inputs** → free idempotency/resumability.
- `rule all` lists the final target(s); the single entrypoint is `snakemake --cores 1`.
- Our steps mutate external state (DB/broker), not files, so each rule **`touch`es a marker file** (e.g. `results/markers/species.done`) on success; downstream rules depend on those markers. This is the standard "flag file" pattern for side-effecting pipelines.
- Optional runtime params come from `--config key=value` (e.g. `species_query=...`, `audio_dir=...`, `min_confidence=0.5`).

### Concept primer — Kafka (new to you)
- A **broker** holds **topics**; a topic is an append-only log split into **partitions**; each message has an **offset**.
- A **producer** appends messages; a **consumer** reads from an offset forward. With a fresh **group id** + `auto.offset.reset=earliest`, a consumer reads from offset 0.
- "Read all messages present at execution time" = start at earliest, poll until you reach the **high-water mark (end of partition)**, then stop. We implement exactly that: drain-then-exit.
- The classic Docker gotcha is **advertised listeners** — the broker must advertise `localhost:9092` so a client on the host can reconnect after the initial handshake.

---

## Rubric → phase coverage map
- **I2 minimal (10)** → Phase 3 (upload + unique id + metadata link)
- **I2 željeni (10)** → Phase 4 (classify + MinIO log + results in Mongo, linked)
- **I3 minimal (10)** → Phase 2 (de-duplicated taxonomy) + Phase 4 (linked results)
- **I3 željeni a (5)** → Phase 5 (Kafka observations, flexible schema)
- **I3 željeni b (5)** → Phase 6 (fuzzy filter + cleaning/transform → CSV)
- **Single-entrypoint orchestration** → Phase 7

---

## Phase 0 — Infrastructure & skeleton

**Goal:** Stand up MongoDB, MinIO, and Kafka in Docker and prove Python can reach all three.

**Files:**
- `docker-compose.yml` — services: `mongo` (mongo:7, 27017), `minio` (minio/minio, 9000 API + 9001 console), `kafka` (KRaft single-node, 9092). Optional: `mongo-express` for eyeballing data.
- `.env.example` + `.env` — `MONGO_URI`, `MINIO_ENDPOINT/ACCESS/SECRET`, `KAFKA_BOOTSTRAP`, bucket/topic/db names.
- `config.yaml` — `audio_dir`, `audio_location` (single lon/lat for the folder), `taxonomy_base_url`, `classify_url`, `kafka_topic`, `min_confidence`, `fuzzy_threshold`.
- `requirements.txt`; `src/birdpipeline/__init__.py`, `config.py`, `db.py` (pymongo client + collections + index creation), `storage.py` (MinIO client + `ensure_bucket`).
- `README.md` (setup), `.gitignore` (venv, .env, results, data/audio).

**Key decisions:** single-node **KRaft** Kafka (no Zookeeper) for simplicity; set `KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092`. `db.py`/`storage.py` are the only places that construct clients (reused everywhere). Create Mongo indexes idempotently on startup.

**Verify before moving on:** `docker compose up -d` → all healthy; a scratch script connects to Mongo (`ping`), creates+lists a MinIO bucket, and produces+consumes one Kafka test message; MinIO console loads at `:9001`.

**Complexity:** Medium. **Pitfalls:** Kafka advertised-listener misconfig (consumer hangs/refuses) — the #1 infra trap; port clashes; MinIO needs the bucket created before first use.

---

## Phase 1 — Discovery spike (do this before any schema design)

**Goal:** Pin down the real taxonomy data source and the classify response shape, and **choose the join key**.

**Files:** `docs/api-notes.md` (findings), `tests/fixtures/taxonomy_sample.json` + `tests/fixtures/classify_sample.json` (captured real payloads), `scratch/spike.py` (throwaway).

**Key decisions / actions:**
- Open `https://aves.regoch.net` → DevTools → Network → reload → find the XHR the SPA calls for the table. Record: URL, **pagination params** (page/limit/skip + how to detect the last page/total), and **every field** incl. any GBIF key. Save one page as a fixture.
- Send one real `POST /api/classify` with a sample audio (`curl -F "file=@bird.wav" https://aves.regoch.net/api/classify`); save the JSON. Identify the **species identifier field** and the **confidence/score field**; note whether it returns one or many candidates.
- Decide the join key (see Architecture) and write it down. Decide what counts as a **"positive" classification** (confidence ≥ `min_confidence`).
- **Fallback** if no JSON endpoint exists (pure HTML in the SPA shell): render with Playwright/`requests-html`, or read the JSON the SPA embeds. Prefer the discovered JSON endpoint.

**Verify:** `spike.py` fetches one taxonomy page into structured records and one parsed classify response, both saved as fixtures; `api-notes.md` states the chosen join key and the positive-classification rule.

**Complexity:** Medium (mostly investigation). **Pitfalls:** assuming a field shape and skipping the capture; missing the pagination/last-page signal; the classifier returning a name (not a code), which forces the fuzzy linking path. **This is the painful-to-undo phase — don't shortcut it.**

---

## Phase 2 — Taxonomy collection (I3 minimal, part 1)

**Goal:** Fetch all species and upsert into `species` with no duplicates; skip if already populated.

**Files:** `src/birdpipeline/taxonomy.py` (argparse CLI).

**Key decisions:** paginate the endpoint from Phase 1 until exhausted; **upsert** keyed on the join key (`update_one(..., upsert=True)`) so re-runs add nothing; store raw fields + `canonicalName_norm`; **skip-if-exists** = if `species` count > 0 and not `--force`, return early (satisfies the spec's "skip if already present"). Be polite (small delay/retry between pages).

**Verify:** doc count matches the site's total; **re-run leaves the count unchanged** (idempotent); a unique index prevents dupes; spot-check a known species.

**Complexity:** Low–Medium. **Pitfalls:** wrong/missing unique key → silent duplicates; off-by-one or infinite pagination; non-idempotent re-runs.

---

## Phase 3 — Audio → MinIO + metadata (I2 minimal)

**Goal:** Upload every file in the target dir to MinIO, uniquely identified and retrievable, with metadata linked in Mongo.

**Files:** `src/birdpipeline/audio_upload.py`.

**Key decisions:** enumerate `audio_dir`; per file generate **`object_key = uuid4 + ext`** (uniqueness even for duplicate filenames); upload to `bird-audio`; insert an `audio_files` doc `{ _id, object_key, bucket, original_filename, location:{lon,lat from config}, size, etag, uploaded_at }`. All files in the folder share the one configured location (per spec simplification). Make re-runs safe (skip already-uploaded by a content hash or a processed marker).

**Verify:** objects visible in MinIO console; download-by-key returns the original bytes; one Mongo doc per file with correct filename + location; keys are unique.

**Complexity:** Low. **Pitfalls:** colliding keys if you key on filename; forgetting `ensure_bucket`; double-processing on re-run.

---

## Phase 4 — Classification (I2 željeni + I3 minimal link)

**Goal:** Classify each uploaded file, log the request to MinIO, and store linked results in Mongo.

**Files:** extend `src/birdpipeline/classify.py` (or fold into `audio_upload.py` as a second pass).

**Key decisions:** for each `audio_files` doc, `POST /api/classify` with `file` multipart; write a **request/response log** (JSON: filename, object key, status, timing, raw response) to the `classify-logs` bucket; parse results per Phase 1 and insert into `classifications` `{ audio_file_id, object_key, species_code, species_name, confidence, is_positive, log_key, classified_at }`, **linked to `species`** by the join key (exact, else rapidfuzz fallback). Handle 422/errors gracefully and keep going. Add light retry/timeout.

**Verify:** a log object per call in MinIO; each `classifications` doc resolves to a real `species`; confidence + positive flag stored; failures logged, not fatal.

**Complexity:** Medium. **Pitfalls:** wrong multipart field name (must be `file`); assuming response shape instead of using the Phase-1 fixture; unmatched species code with no fuzzy fallback; one bad file aborting the batch.

---

## Phase 5 — Kafka observations (I3 željeni a)

**Goal:** Consume all observation messages currently on the broker and store them with their flexible schema.

**Files:** `src/birdpipeline/kafka_consume.py` (graded) and `src/birdpipeline/kafka_produce.py` (demo seeder).

**Key decisions:** **Producer (demo):** publish several observations with a **common core** (`species_code`, `location:{lon,lat}`) but **deliberately varying biological fields** (body size, temperature, migration status, flight pattern, habitat…) to prove flexible schema. **Consumer:** fresh group id + `earliest`, **drain to end-of-partition then exit**; insert each message **as-is** into `observations` (preserve arbitrary fields; add `_ingested_at`). Index `observations` on `species_code`.

**Verify:** produce N varied messages → consumer stores exactly N docs with **differing field sets**; re-running the consumer with a new group re-reads all (expected); core fields (species + location) always present.

**Complexity:** Medium. **Pitfalls:** consumer never terminating (must stop at high-water mark); coercing/normalizing away the flexible fields (don't — store raw); offset/group confusion on re-runs.

---

## Phase 6 — Report: fuzzy filter + cleaning (I3 željeni b)

**Goal:** Generate a cleaned CSV of every species with ≥1 positive classification, with an optional fuzzy filter by species name.

**Files:** `src/birdpipeline/report.py`.

**Key decisions:** find species with ≥1 **positive** classification (confidence ≥ `min_confidence`); per species compute **count of classified observations** and join **relevant observation data** from `observations` (by species code); **clean/transform** (normalize names, cast lon/lat to float, drop nulls/dupes, flatten differing bio fields into columns or a JSON column) with `pandas`; write `results/report.csv` (cols: species name, classified-observation count, relevant observation data). **Optional `--config species_query="..."`** → **rapidfuzz** filter on species name above `fuzzy_threshold`.

**Verify:** CSV has the required columns and only ≥1-positive species; counts match Mongo; cleaning visible (typed coords, no dupes); `species_query` narrows rows by approximate name; empty-result case handled.

**Complexity:** Medium. **Pitfalls:** join key mismatch yields empty/duplicated rows; ragged bio fields breaking the DataFrame (handle missing columns); fuzzy threshold too strict/loose.

---

## Phase 7 — Snakemake single entrypoint

**Goal:** Orchestrate Phases 2–6 into one `snakemake` command with marker-file dependencies and runtime params.

**Files:** `Snakefile`, finalize `config.yaml`, optional `run.ps1`/`run.sh` wrapper.

**Key decisions:** one rule per step, each `touch`ing a marker; DAG = `collect_taxonomy → {process_audio, consume_observations} → generate_report`; `rule all` targets `results/report.csv`. `process_audio` and `consume_observations` both depend on the species marker and can run in parallel. Pass-through params via `config` (`audio_dir`, `min_confidence`, `species_query`, `fuzzy_threshold`, `force`). Scripts stay standalone-runnable (Snakemake just calls `python -m birdpipeline.<step>`), so debugging never requires Snakemake.

**Verify:** from a **fresh DB/broker**, `docker compose up -d` then `snakemake --cores 1` runs all the way to `report.csv`; a second run is **incremental** (no redundant work); `snakemake --cores 1 --config species_query="wren"` applies the fuzzy filter; deleting a marker re-runs just that step.

**Complexity:** Medium. **Pitfalls:** modeling side-effecting steps as file targets without markers (Snakemake can't see DB writes); wrong input/output wiring breaking the DAG; treating the broker as repeatable (document that re-running the consumer re-reads).

---

## Hardest parts & simplest viable approach

1. **The identity/join key across taxonomy ↔ classifier ↔ Kafka.** *Simplest:* resolve it in the Phase-1 spike before any schema work; key `species` on the GBIF `speciesKey` and keep a normalized name; make the producer emit that key; map classifier output by exact key, else **rapidfuzz** on name. Flagged as painful-to-undo.
2. **Kafka in Docker + "read all current messages then stop."** *Simplest:* single-node **KRaft** broker with `advertised.listeners=localhost:9092`; `confluent-kafka` consumer with a throwaway group, `earliest`, **drain to high-water mark then break**. Avoid Zookeeper.
3. **Taxonomy from an undocumented SPA + an undocumented classify response.** *Simplest:* DevTools Network tab to find the real JSON endpoint (then it's plain paginated `requests`); capture one real classify response as a fixture and code to that. Fallback to a headless-render scrape only if no JSON endpoint exists.

---

## Dependencies

**Python (`requirements.txt`):** `snakemake`, `pymongo`, `minio`, `confluent-kafka`, `requests`, `rapidfuzz`, `pandas`, `python-dotenv`, `PyYAML`. Optional: `tenacity` (retries); `playwright`/`requests-html` only if the taxonomy fallback is needed.

**Docker services (`docker-compose.yml`):** `mongo:7` (27017), `minio/minio` (9000 API, 9001 console), single-node **KRaft Kafka** (9092). Optional: `mongo-express` (UI).

---

## End-to-end verification (definition of done)
1. `docker compose up -d` → Mongo, MinIO, Kafka healthy.
2. Drop a few real bird recordings into `data/audio/`; run `python -m birdpipeline.kafka_produce` to seed observations.
3. `snakemake --cores 1` completes to `results/report.csv`.
4. Confirm: `species` populated & dupe-free; `bird-audio` + `classify-logs` objects exist and are retrievable by key; `audio_files`/`classifications` linked to species with confidence; `observations` hold varied-schema docs; CSV lists ≥1-positive species with counts + observation data.
5. `snakemake --cores 1 --config species_query="<name>"` → fuzzy-filtered CSV.
6. Re-run `snakemake` → incremental (no redundant work).
7. Push to GitHub with README run instructions.

## Open items to confirm during build (not blockers)
- Exact taxonomy endpoint + pagination + GBIF key field (Phase 1).
- Exact `/api/classify` response fields + confidence scale (Phase 1).
- Whether the course mandates a specific Kafka message schema; if so, mirror it in the producer.
