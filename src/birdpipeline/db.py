from pymongo import MongoClient, ASCENDING
from .config import MONGO_URI, MONGO_DB

_client = None

def get_client():
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI)
    return _client

def get_db():
    return get_client()[MONGO_DB]

def get_collections():
    db = get_db()
    return {
        "species": db["species"],
        "observations": db["observations"],
        "audio_files": db["audio_files"],
        "classifications": db["classifications"]
    }

def ensure_indexes():
    cols = get_collections()
    cols["species"].create_index("canonicalName_norm", unique=True, sparse=True)
    cols["species"].create_index("speciesKey", unique=True, sparse=True)  # ← dodaj ovo
    cols["audio_files"].create_index("object_key", unique=True)
    cols["observations"].create_index("species_code")
    cols["classifications"].create_index("species_key")
    print("Indexes ensured.")