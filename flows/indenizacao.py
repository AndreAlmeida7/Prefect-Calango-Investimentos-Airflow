"""Pipeline de indenização diária da Calango Agro.

Sem agendamento próprio: é disparado pelo evento `calango.agro.coleta.concluida`,
emitido pela coleta somente quando ela termina com sucesso (trigger declarado
no prefect.yaml). Recebe apenas a data de referência e lê a coleta oficial do
dia no armazenamento compartilhado.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run

from calango_agro import armazenamento
from calango_agro.config import MARGEM_ALERTA, PREVISAO_MAXIMA_ALERTA_MM, TZ, VERSAO_REGRAS
from calango_agro.regras import (
    ALERTA,
    CONFERENCIA_MANUAL,
    INDENIZACAO,
    SEM_ACAO,
    decidir_apolice,
)

COLUNAS_TABELA = (
    "apolice_id",
    "municipio",
    "cultura",
    "limite_chuva_mm",
    "chuva_30d_mm",
    "previsao_7d_mm",
    "valor_indenizacao",
    "motivo",
)


@task(name="carregar-coleta-oficial", retries=3, retry_delay_seconds=[5, 15, 30], cache_policy=NO_CACHE)
def carregar_coleta_oficial(data_ref: str) -> dict:
    coleta = armazenamento.ler_json(f"{armazenamento.dir_coleta(data_ref)}/coleta.json")
    if coleta.get("status_coleta") != "sucesso" or coleta.get("data_referencia") != data_ref:
        raise ValueError(f"coleta oficial de {data_ref} inconsistente: {coleta.get('status_coleta')}")
    return coleta


@task(name="decidir-apolices", cache_policy=NO_CACHE)
def decidir_apolices(coleta: dict, margem_alerta: float, previsao_maxima_mm: float) -> list[dict]:
    por_municipio = {m["municipio_id"]: m for m in coleta["municipios"]}
    return [
        decidir_apolice(a, por_municipio.get(a["municipio_id"]), margem_alerta, previsao_maxima_mm)
        for a in coleta["carteira"]["apolices"]
    ]


@task(name="persistir-decisoes", retries=3, retry_delay_seconds=[5, 15, 30], cache_policy=NO_CACHE)
def persistir_decisoes(documento: dict) -> list[str]:
    base = armazenamento.dir_indenizacao(documento["data_referencia"])
    gravados = []
    for destino in (f"{base}/execucoes/{documento['flow_run_id']}", base):
        gravados.append(armazenamento.gravar_json(f"{destino}/decisoes.json", documento))
        gravados.append(armazenamento.gravar_csv(f"{destino}/decisoes.csv", documento["decisoes"]))
    return gravados


def _tabela(decisoes: list[dict], tipo: str) -> list[dict]:
    return [{c: d[c] for c in COLUNAS_TABELA} for d in decisoes if d["decisao"] == tipo]


def _logar_decisoes(logger, data_ref: str, decisoes: list[dict]) -> None:
    """Uma linha por apólice relevante: é o que o financeiro e a auditoria leem."""
    por_tipo = {t: [d for d in decisoes if d["decisao"] == t] for t in (INDENIZACAO, ALERTA, CONFERENCIA_MANUAL)}

    logger.info("== Indenizações %s: %d ==", data_ref, len(por_tipo[INDENIZACAO]))
    for d in por_tipo[INDENIZACAO]:
        logger.info(
            "INDENIZAÇÃO %s | %s | %s | chuva 30d %.1f mm < limite %s mm | R$ %s x %s = R$ %s",
            d["apolice_id"], d["municipio"], d["cultura"], d["chuva_30d_mm"], d["limite_chuva_mm"],
            d["valor_segurado"], d["fator_indenizacao"], d["valor_indenizacao"],
        )
    logger.info("== Alertas %s: %d ==", data_ref, len(por_tipo[ALERTA]))
    for d in por_tipo[ALERTA]:
        logger.warning(
            "ALERTA %s | %s | %s | chuva 30d %.1f mm (limite %s mm) | previsão 7d %.1f mm",
            d["apolice_id"], d["municipio"], d["cultura"], d["chuva_30d_mm"], d["limite_chuva_mm"],
            d["previsao_7d_mm"],
        )
    logger.info("== Conferência manual %s: %d ==", data_ref, len(por_tipo[CONFERENCIA_MANUAL]))
    for d in por_tipo[CONFERENCIA_MANUAL]:
        logger.warning("CONFERÊNCIA MANUAL %s | %s | %s", d["apolice_id"], d["municipio"], d["motivo"])


def _artefatos(documento: dict) -> None:
    data_ref, decisoes, r = documento["data_referencia"], documento["decisoes"], documento["resumo"]
    for tipo, chave in (
        (INDENIZACAO, "indenizacoes"),
        (ALERTA, "alertas"),
        (CONFERENCIA_MANUAL, "conferencia-manual"),
    ):
        linhas = _tabela(decisoes, tipo)
        if linhas:
            create_table_artifact(key=chave, table=linhas, description=f"{chave} {data_ref}")
    create_markdown_artifact(
        key="indenizacao-resumo",
        markdown=(
            f"## Indenização {data_ref}\n\n"
            "| indenizações | total R$ | alertas | conferência manual | sem ação |\n"
            "|---|---|---|---|---|\n"
            f"| {r['indenizacoes']} | {r['total_indenizacoes_rs']} | {r['alertas']} | "
            f"{r['conferencia_manual']} | {r['sem_acao']} |\n\n"
            f"Coleta usada: flow run `{documento['coleta_flow_run_id']}`"
        ),
    )


@flow(name="indenizacao-diaria", flow_run_name="indenizacao-{data_referencia}")
def indenizacao_diaria(
    data_referencia: str,
    margem_alerta: float = MARGEM_ALERTA,
    previsao_maxima_alerta_mm: float = PREVISAO_MAXIMA_ALERTA_MM,
) -> dict:
    logger = get_run_logger()
    data_ref = date.fromisoformat(data_referencia).isoformat()  # valida o formato

    coleta = carregar_coleta_oficial(data_ref)
    decisoes = decidir_apolices(coleta, margem_alerta, previsao_maxima_alerta_mm)

    def contar(tipo: str) -> int:
        return sum(1 for d in decisoes if d["decisao"] == tipo)

    total_rs = sum(
        (Decimal(d["valor_indenizacao"]) for d in decisoes if d["decisao"] == INDENIZACAO),
        Decimal("0.00"),
    )
    documento = {
        "data_referencia": data_ref,
        "flow_run_id": str(flow_run.id),
        "gerado_em": datetime.now(TZ).isoformat(),
        "coleta_flow_run_id": coleta["flow_run_id"],
        "carteira_sha256": coleta["carteira"]["sha256"],
        "versao_regras": VERSAO_REGRAS,
        "parametros": {
            "margem_alerta": margem_alerta,
            "previsao_maxima_alerta_mm": previsao_maxima_alerta_mm,
        },
        "resumo": {
            "apolices": len(decisoes),
            "indenizacoes": contar(INDENIZACAO),
            "total_indenizacoes_rs": str(total_rs),
            "alertas": contar(ALERTA),
            "conferencia_manual": contar(CONFERENCIA_MANUAL),
            "sem_acao": contar(SEM_ACAO),
        },
        "decisoes": decisoes,
    }

    _logar_decisoes(logger, data_ref, decisoes)
    gravados = persistir_decisoes(documento)
    logger.info("Decisões gravadas em: %s", gravados)
    logger.info("Resumo %s: %s", data_ref, documento["resumo"])
    _artefatos(documento)
    return {"data_referencia": data_ref, **documento["resumo"]}


if __name__ == "__main__":
    import sys

    indenizacao_diaria(sys.argv[1])
