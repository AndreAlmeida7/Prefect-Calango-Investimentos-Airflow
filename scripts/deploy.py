"""Script de deploy da Calango Agro.

1. Provisiona o Prefect (work pool, rate limit, Secret Block, bloco de armazenamento)
   via scripts/setup_prefect.py.
2. Registra os deployments declarados no prefect.yaml (coleta agendada às 06:00
   America/Sao_Paulo e indenização disparada por evento).

Roda dentro da imagem dos workers:  docker compose run --rm setup
"""

import os
import subprocess
import sys

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
sys.path.insert(0, os.path.join(RAIZ, "scripts"))

import setup_prefect  # noqa: E402


def main() -> None:
    setup_prefect.main()
    print("[..] registrando deployments (prefect deploy --all)")
    subprocess.run(["prefect", "--no-prompt", "deploy", "--all"], cwd=RAIZ, check=True)
    print("[ok] deploy concluído: http://localhost:4200/deployments")


if __name__ == "__main__":
    main()
