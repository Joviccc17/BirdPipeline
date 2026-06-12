import argparse
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path
from rapidfuzz import process, fuzz
from .db import get_collections
from .config import load_config

def fuzzy_filter_species(species_list, query, threshold=80):
    if not query:
        return species_list
    
    names = [s.get("canonicalName", "") for s in species_list]
    results = process.extract(query, names, scorer=fuzz.partial_ratio, limit=None)
    matched_names = {name for name, score, _ in results if score >= threshold}
    return [s for s in species_list if s.get("canonicalName", "") in matched_names]

def generate_report(config, species_query=None, output_path="results/report.csv"):
    cols = get_collections()
    species_col = cols["species"]
    class_col = cols["classifications"]
    obs_col = cols["observations"]

    min_confidence = config.get("min_confidence", 0.5)
    fuzzy_threshold = config.get("fuzzy_threshold", 80)

    print("Generating report...")

    # Find species with at least 1 positive classification
    positive_species_keys = class_col.distinct(
        "species_key",
        {"is_positive": True, "species_key": {"$ne": None}}
    )

    if not positive_species_keys:
        print("No positive classifications found.")
        return

    print(f"Found {len(positive_species_keys)} species with positive classifications.")

    # Get species docs
    species_docs = list(species_col.find({"speciesKey": {"$in": positive_species_keys}}))

    # Apply fuzzy filter if query provided
    if species_query:
        print(f"Applying fuzzy filter: '{species_query}' (threshold={fuzzy_threshold})")
        species_docs = fuzzy_filter_species(species_docs, species_query, fuzzy_threshold)
        print(f"  {len(species_docs)} species after filter.")

    if not species_docs:
        print("No species matched the filter.")
        return

    rows = []
    for species in species_docs:
        species_key = species.get("speciesKey")
        canonical_name = species.get("canonicalName", "")

        # Count positive classifications
        classification_count = class_col.count_documents({
            "species_key": species_key,
            "is_positive": True
        })

        # Get observations for this species
        observations = list(obs_col.find({"species_key": species_key}))

        # Extract relevant observation data
        habitats = list({o.get("habitat") for o in observations if o.get("habitat")})
        locations = [o.get("location") for o in observations if o.get("location")]
        
        lons = []
        lats = []
        for loc in locations:
            if loc:
                try:
                    lons.append(float(loc.get("lon", 0)))
                    lats.append(float(loc.get("lat", 0)))
                except (TypeError, ValueError):
                    pass

        avg_lon = round(sum(lons) / len(lons), 4) if lons else None
        avg_lat = round(sum(lats) / len(lats), 4) if lats else None

        # Collect biological fields
        body_sizes = [o.get("body_size_cm") for o in observations if o.get("body_size_cm")]
        avg_body_size = round(sum(body_sizes) / len(body_sizes), 2) if body_sizes else None

        rows.append({
            "species_name": canonical_name,
            "family": species.get("family", ""),
            "order": species.get("order", ""),
            "classified_observation_count": classification_count,
            "observation_count": len(observations),
            "habitats": ", ".join(habitats) if habitats else "",
            "avg_lon": avg_lon,
            "avg_lat": avg_lat,
            "avg_body_size_cm": avg_body_size,
            "generated_at": datetime.now(timezone.utc).isoformat()
        })

    # Create DataFrame and clean
    df = pd.DataFrame(rows)
    df = df.dropna(subset=["species_name"])
    df = df.drop_duplicates(subset=["species_name"])
    df = df.sort_values("classified_observation_count", ascending=False)

    # Save CSV
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False)
    print(f"\nReport saved to {output_path}")
    print(df.to_string(index=False))

def main():
    parser = argparse.ArgumentParser(description="Generate bird report CSV")
    parser.add_argument("--species-query", type=str, default=None,
                        help="Fuzzy filter by species name")
    parser.add_argument("--output", type=str, default="results/report.csv",
                        help="Output CSV path")
    args = parser.parse_args()

    config = load_config()
    generate_report(config, species_query=args.species_query, output_path=args.output)

if __name__ == "__main__":
    main()