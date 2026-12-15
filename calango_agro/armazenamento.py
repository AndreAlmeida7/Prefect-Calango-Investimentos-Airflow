"""Persistência do resultado diário, acessível a qualquer worker.

Usa um bloco WritableFileSystem do Prefect, escolhido por nome em
CALANGO_STORAGE_BLOCK. No lab é um LocalFileSystem em /data/calango, volume
Docker montado em todos os workers. Em produção com vários hosts, basta apontar
para um bloco S3Bucket/GCS/Azure: o código não muda. Layout, particionado pela
data de referência:

    coleta/dt=AAAA-MM-DD/coleta.json                       versão oficial (só sucesso)
    coleta/dt=AAAA-MM-DD/carteira.csv                      carteira usada no dia
    coleta/dt=AAAA-MM-DD/execucoes/<flow_run_id>/...       toda execução, inclusive falhas
    indenizacao/dt=AAAA-MM-DD/decisoes.json|.csv           decisão por apólice
    indenizacao/dt=AAAA-MM-DD/execucoes/<flow_run_id>/...

Cada execução grava sua própria pasta em execucoes/<flow_run_id>/, que nunca é
sobrescrita: reprocessar um dia atualiza a versão oficial, mas o histórico fica.
"""

from __future__ import annotations

import csv
import io
import json
from functools import lru_cache

from prefect.blocks.core import Block

from calango_agro.config import BLOCO_ARMAZENAMENTO


@lru_cache(maxsize=1)
def _bloco():
    return Block.load(BLOCO_ARMAZENAMENTO)


def limpar_cache() -> None:
    _bloco.cache_clear()


def gravar_bytes(caminho: str, conteudo: bytes) -> str:
    _bloco().write_path(caminho, conteudo)
    return caminho


def ler_bytes(caminho: str) -> bytes:
    try:
        return _bloco().read_path(caminho)
    except Exception as exc:  # local: FileNotFoundError/ValueError; S3: ClientError
        raise FileNotFoundError(f"objeto não encontrado no armazenamento: {caminho} ({type(exc).__name__})") from None


def gravar_json(caminho: str, dados) -> str:
    return gravar_bytes(
        caminho, json.dumps(dados, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    )


def ler_json(caminho: str):
    return json.loads(ler_bytes(caminho))


def gravar_csv(caminho: str, linhas: list[dict]) -> str:
    buffer = io.StringIO()
    if linhas:
        escritor = csv.DictWriter(buffer, fieldnames=list(linhas[0].keys()), delimiter=";")
        escritor.writeheader()
        escritor.writerows(linhas)
    return gravar_bytes(caminho, buffer.getvalue().encode("utf-8-sig"))


# ---- caminhos -------------------------------------------------------------

def dir_coleta(data_ref: str) -> str:
    return f"coleta/dt={data_ref}"


def dir_indenizacao(data_ref: str) -> str:
    return f"indenizacao/dt={data_ref}"
