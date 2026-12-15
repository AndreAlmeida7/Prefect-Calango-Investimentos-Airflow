import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

# Os testes usam um bloco LocalFileSystem num diretório temporário
os.environ.setdefault("CALANGO_STORAGE_BLOCK", "local-file-system/calango-testes")
