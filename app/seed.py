import os

from .ingest import ingest_directory
from .storage import initialize


if __name__ == "__main__":
    initialize()
    result = ingest_directory(os.getenv("DATA_DIR", "data"), os.getenv("SEED_TENANT_ID", "amber-fields-demo"))
    print(result)
