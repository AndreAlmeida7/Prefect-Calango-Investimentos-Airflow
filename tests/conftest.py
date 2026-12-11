import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

# Os testes usam um bloco LocalFileSystem no lugar do S3/MinIO
os.environ.setdefault("CALANGO_STORAGE_BLOCK", "local-file-system/calango-testes")
