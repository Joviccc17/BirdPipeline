import os
import uuid
import hashlib
import argparse
from datetime import datetime, timezone
from pathlib import Path
from minio import Minio
from .db import get_collections, ensure_indexes
from .storage import ensure_bucket, get_client
from .config import load_config

def get_file_hash(filepath):
    h = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()

def upload_audio_files(audio_dir, location, bucket_name, force=False):
    cols = get_collections()
    collection = cols["audio_files"]
    client = ensure_bucket(bucket_name)

    audio_path = Path(audio_dir)
    if not audio_path.exists():
        print(f"Audio directory '{audio_dir}' does not exist.")
        return

    files = list(audio_path.glob("*.mp3")) + list(audio_path.glob("*.wav"))
    if not files:
        print("No audio files found.")
        return

    print(f"Found {len(files)} audio file(s).")

    uploaded = 0
    skipped = 0

    for filepath in files:
        file_hash = get_file_hash(filepath)

        if not force and collection.count_documents({"file_hash": file_hash}) > 0:
            print(f"  Skipping {filepath.name} (already uploaded)")
            skipped += 1
            continue

        ext = filepath.suffix.lower()
        object_key = f"{uuid.uuid4()}{ext}"

        print(f"  Uploading {filepath.name} → {object_key}")
        client.fput_object(
            bucket_name,
            object_key,
            str(filepath),
            content_type="audio/mpeg" if ext == ".mp3" else "audio/wav"
        )

        stat = client.stat_object(bucket_name, object_key)

        doc = {
            "object_key": object_key,
            "bucket": bucket_name,
            "original_filename": filepath.name,
            "file_hash": file_hash,
            "location": {
                "lon": location["lon"],
                "lat": location["lat"]
            },
            "size": stat.size,
            "etag": stat.etag,
            "uploaded_at": datetime.now(timezone.utc)
        }

        collection.insert_one(doc)
        uploaded += 1
        print(f"  Done. Object key: {object_key}")

    print(f"\nUploaded: {uploaded}, Skipped: {skipped}")

def main():
    parser = argparse.ArgumentParser(description="Upload audio files to MinIO")
    parser.add_argument("--force", action="store_true", help="Re-upload even if already uploaded")
    args = parser.parse_args()

    config = load_config()
    ensure_indexes()

    upload_audio_files(
        audio_dir=config["audio_dir"],
        location=config["audio_location"],
        bucket_name=config["minio_audio_bucket"],
        force=args.force
    )
    print("Audio upload complete.")

if __name__ == "__main__":
    main()