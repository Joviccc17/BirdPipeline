import json
import uuid
import argparse
from datetime import datetime, timezone
from pathlib import Path
from rapidfuzz import process, fuzz
from .db import get_collections, ensure_indexes
from .storage import ensure_bucket, get_client
from .config import load_config
import requests
import io

def find_species_by_name(scientific_name, species_col, fuzzy_threshold=80):
    norm_name = scientific_name.strip().lower()
    
    # Exact match first
    doc = species_col.find_one({"canonicalName_norm": norm_name})
    if doc:
        return doc
    
    # Fuzzy fallback
    all_species = list(species_col.find({}, {"canonicalName_norm": 1, "speciesKey": 1, "canonicalName": 1}))
    names = [s["canonicalName_norm"] for s in all_species]
    
    result = process.extractOne(norm_name, names, scorer=fuzz.ratio)
    if result and result[1] >= fuzzy_threshold:
        matched_name = result[0]
        return next((s for s in all_species if s["canonicalName_norm"] == matched_name), None)
    
    return None

def classify_audio_files(config, force=False):
    cols = get_collections()
    audio_col = cols["audio_files"]
    class_col = cols["classifications"]
    species_col = cols["species"]
    
    classify_url = config["classify_url"]
    fuzzy_threshold = config.get("fuzzy_threshold", 80)
    min_confidence = config.get("min_confidence", 0.5)
    bucket_name = config["minio_audio_bucket"]
    logs_bucket = config["minio_logs_bucket"]
    
    minio_client = ensure_bucket(logs_bucket)
    ensure_bucket(bucket_name)
    
    audio_files = list(audio_col.find({}))
    if not audio_files:
        print("No audio files found in database.")
        return
    
    print(f"Classifying {len(audio_files)} audio file(s)...")
    
    for audio_doc in audio_files:
        audio_id = audio_doc["_id"]
        object_key = audio_doc["object_key"]
        
        if not force and class_col.count_documents({"audio_file_id": audio_id}) > 0:
            print(f"  Skipping {audio_doc['original_filename']} (already classified)")
            continue
        
        print(f"  Classifying {audio_doc['original_filename']}...")
        
        # Download file from MinIO
        response = minio_client.get_object(bucket_name, object_key)
        file_bytes = response.read()
        
        # Send to classify API
        start_time = datetime.now(timezone.utc)
        try:
            api_response = requests.post(
                classify_url,
                files={"file": (audio_doc["original_filename"], file_bytes)},
                timeout=30
            )
            api_response.raise_for_status()
            result = api_response.json()
            status = "success"
        except Exception as e:
            print(f"  Error classifying {audio_doc['original_filename']}: {e}")
            result = {"error": str(e)}
            status = "error"
        
        end_time = datetime.now(timezone.utc)
        
        # Save log to MinIO
        log_key = f"logs/{uuid.uuid4()}.json"
        log_data = {
            "audio_file_id": str(audio_id),
            "object_key": object_key,
            "original_filename": audio_doc["original_filename"],
            "status": status,
            "duration_ms": int((end_time - start_time).total_seconds() * 1000),
            "request_time": start_time.isoformat(),
            "response": result
        }
        
        log_bytes = json.dumps(log_data, indent=2).encode("utf-8")
        minio_client.put_object(
            logs_bucket,
            log_key,
            io.BytesIO(log_bytes),
            length=len(log_bytes),
            content_type="application/json"
        )
        
        if status == "error":
            continue
        
        # Process results
        results = result.get("results", [])
        for detection in results:
            scientific_name = detection.get("scientific_name", "")
            confidence = detection.get("confidence", 0)
            
            species_doc = find_species_by_name(scientific_name, species_col, fuzzy_threshold)
            
            class_doc = {
                "audio_file_id": audio_id,
                "object_key": object_key,
                "scientific_name": scientific_name,
                "common_name": detection.get("common_name", ""),
                "confidence": confidence,
                "is_positive": confidence >= min_confidence,
                "start_time": detection.get("start_time"),
                "end_time": detection.get("end_time"),
                "log_key": log_key,
                "species_key": species_doc.get("speciesKey") if species_doc else None,
                "species_id": species_doc.get("_id") if species_doc else None,
                "classified_at": datetime.now(timezone.utc)
            }
            
            class_col.insert_one(class_doc)
            
            match_info = f"(matched: {species_doc['canonicalName']})" if species_doc else "(no species match)"
            print(f"    {scientific_name} confidence={confidence:.2f} {match_info}")
        
        print(f"  Done. {len(results)} detection(s), log saved to {log_key}")
    
    print("\nClassification complete.")

def main():
    parser = argparse.ArgumentParser(description="Classify audio files")
    parser.add_argument("--force", action="store_true", help="Re-classify already processed files")
    args = parser.parse_args()
    
    config = load_config()
    ensure_indexes()
    classify_audio_files(config, force=args.force)

if __name__ == "__main__":
    main()