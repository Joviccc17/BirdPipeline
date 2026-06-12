import requests
import argparse
from datetime import datetime, timezone
from .db import get_collections, ensure_indexes
from .config import load_config

AVES_URL = "https://aves.regoch.net/aves.json"

def fetch_taxonomy():
    print("Fetching taxonomy from aves.regoch.net...")
    response = requests.get(AVES_URL, timeout=30)
    response.raise_for_status()
    data = response.json()
    print(f"Fetched {len(data)} species.")
    return data

def normalize_name(name):
    if not name:
        return ""
    return name.strip().lower()

def upsert_species(species_list, force=False):
    cols = get_collections()
    collection = cols["species"]

    if not force and collection.count_documents({}) > 0:
        print("Species collection already populated. Skipping. Use --force to re-import.")
        return

    upserted = 0
    skipped = 0

    for species in species_list:
        species_key = species.get("speciesKey")
        canonical_name = species.get("canonicalName", "")

        if not species_key and not canonical_name:
            skipped += 1
            continue

        doc = {
            **species,
            "canonicalName_norm": normalize_name(canonical_name),
            "imported_at": datetime.now(timezone.utc)
        }

        filter_key = {"speciesKey": species_key} if species_key else \
                     {"canonicalName_norm": normalize_name(canonical_name)}

        collection.update_one(filter_key, {"$set": doc}, upsert=True)
        upserted += 1

    print(f"Upserted: {upserted}, Skipped: {skipped}")

def main():
    parser = argparse.ArgumentParser(description="Fetch and store bird taxonomy")
    parser.add_argument("--force", action="store_true", help="Re-import even if collection exists")
    args = parser.parse_args()

    ensure_indexes()
    species_list = fetch_taxonomy()
    upsert_species(species_list, force=args.force)
    print("Taxonomy collection complete.")

if __name__ == "__main__":
    main()