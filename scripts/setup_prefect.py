"""Provisiona no Prefect server tudo o que os flows precisam (idempotente):

  - work pool `calango-pool` (process)
  - Secret Block `owm-api-key` com a chave da OpenWeatherMap
  - LocalFileSystem `calango-armazenamento` no volume compartilhado /data/calango
  - Global concurrency limit `openweathermap-api` com slot decay (rate limit)

A chave da OWM é lida de OWM_API_KEY (se exportada no shell) ou pedida via
getpass — nunca é impressa, gravada em arquivo ou passada como argumento.
Chamado por scripts/deploy.py (docker compose run --rm setup).
"""

from __future__ import annotations

import getpass
import os
import sys

from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import (
    GlobalConcurrencyLimitCreate,
    GlobalConcurrencyLimitUpdate,
    WorkPoolCreate,
)
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound
from prefect.filesystems import LocalFileSystem

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from calango_agro.config import BLOCO_ARMAZENAMENTO, BLOCO_OWM_API_KEY, RATE_LIMIT_OWM  # noqa: E402

WORK_POOL = os.getenv("CALANGO_WORK_POOL", "calango-pool")
# Volume Docker montado em todos os workers (docker-compose.yml)
DIRETORIO_DADOS = os.getenv("CALANGO_DATA_DIR", "/data/calango")
# Plano free da OWM: 60 chamadas/min. Margem: 50 slots, devolvidos a 50/60 por segundo.
OWM_LIMITE = int(os.getenv("OWM_RATE_LIMIT_POR_MINUTO", "50"))


def work_pool(client) -> None:
    try:
        client.create_work_pool(WorkPoolCreate(name=WORK_POOL, type="process"))
        print(f"[ok] work pool '{WORK_POOL}' criado")
    except ObjectAlreadyExists:
        print(f"[ok] work pool '{WORK_POOL}' já existe")


def segredo_owm() -> None:
    chave = os.getenv("OWM_API_KEY", "").strip()
    if not chave:
        try:
            Secret.load(BLOCO_OWM_API_KEY)
            resposta = input(f"Secret '{BLOCO_OWM_API_KEY}' já existe. Substituir? [s/N] ")
            if resposta.strip().lower() != "s":
                print(f"[ok] Secret '{BLOCO_OWM_API_KEY}' mantido")
                return
        except ValueError:
            pass
        chave = getpass.getpass("API key da OpenWeatherMap (não será exibida): ").strip()
    if not chave:
        raise SystemExit("API key vazia")
    Secret(value=chave).save(BLOCO_OWM_API_KEY, overwrite=True)
    print(f"[ok] Secret Block '{BLOCO_OWM_API_KEY}' gravado")


def armazenamento() -> None:
    nome = BLOCO_ARMAZENAMENTO.split("/", 1)[1]
    LocalFileSystem(basepath=DIRETORIO_DADOS).save(nome, overwrite=True)
    print(f"[ok] LocalFileSystem '{nome}' -> {DIRETORIO_DADOS} (volume calango-dados)")


def rate_limit_owm(client) -> None:
    decaimento = round(OWM_LIMITE / 60, 4)
    try:
        client.read_global_concurrency_limit_by_name(RATE_LIMIT_OWM)
        client.update_global_concurrency_limit(
            RATE_LIMIT_OWM,
            GlobalConcurrencyLimitUpdate(limit=OWM_LIMITE, slot_decay_per_second=decaimento, active=True),
        )
    except ObjectNotFound:
        client.create_global_concurrency_limit(
            GlobalConcurrencyLimitCreate(
                name=RATE_LIMIT_OWM, limit=OWM_LIMITE, slot_decay_per_second=decaimento, active=True
            )
        )
    print(f"[ok] rate limit '{RATE_LIMIT_OWM}': {OWM_LIMITE} chamadas/min")


def main() -> None:
    with get_client(sync_client=True) as client:
        work_pool(client)
        rate_limit_owm(client)
    segredo_owm()
    armazenamento()


if __name__ == "__main__":
    main()
