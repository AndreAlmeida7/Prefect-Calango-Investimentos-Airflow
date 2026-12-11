"""Pipeline de coleta climática diária da Calango Agro.

Agendado às 06:00 (America/Sao_Paulo). Para cada município da carteira
(consultado uma única vez) captura em paralelo, via .map() do Prefect:
  - Open-Meteo: chuva acumulada dos 30 dias anteriores, chuva prevista de hoje
    a +6 dias e temperatura atual;
  - OpenWeatherMap: temperatura atual.
Marca o município como suspeito se as temperaturas divergirem > 3 °C, segue em
frente quando um município falha e termina com falha se > 20% falharem.
Ao terminar com sucesso emite o evento que dispara a indenização.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from functools import lru_cache
from pathlib import Path

from prefect import flow, get_run_logger, task, unmapped
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.concurrency.sync import rate_limit
from prefect.events import emit_event
from prefect.futures import wait
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner

from calango_agro import armazenamento
from calango_agro.carteira import ler_carteira, municipios_unicos
from calango_agro.clientes import ErroAPI, consultar_open_meteo, consultar_openweathermap
from calango_agro.config import (
    BLOCO_OWM_API_KEY,
    EVENTO_COLETA_CONCLUIDA,
    LIMIAR_DIFERENCA_TEMPERATURA_C,
    LIMIAR_FALHA_MUNICIPIOS,
    RATE_LIMIT_OWM,
    RECURSO_COLETA_PREFIXO,
    TZ,
)
from calango_agro.regras import FALHA, OK, SUSPEITO, coleta_deve_falhar, municipio_suspeito


class ColetaComFalha(Exception):
    pass


def _deve_retentar(task, task_run, state) -> bool:
    """Não insiste em erros definitivos (401/404, dados inválidos)."""
    try:
        state.result()
    except ErroAPI as exc:
        return exc.retentavel
    except Exception:
        return True
    return True


RETRIES = dict(
    retries=3,
    retry_delay_seconds=[5, 20, 60],
    retry_jitter_factor=0.5,
    retry_condition_fn=_deve_retentar,
    cache_policy=NO_CACHE,
)


@lru_cache(maxsize=1)
def _owm_api_key() -> str:
    """Carregada do Secret Block dentro do worker; nunca vira parâmetro de task."""
    erro = None
    try:
        return Secret.load(BLOCO_OWM_API_KEY).get()
    except Exception as exc:
        erro = ErroAPI(
            f"Secret Block '{BLOCO_OWM_API_KEY}' indisponível ({type(exc).__name__})",
            retentavel=False,
        )
    raise erro


def resolver_data_referencia(data_referencia: str | None) -> date:
    """A coleta é sempre de 'hoje' em America/Sao_Paulo: as APIs devolvem a
    temperatura atual e janelas relativas ao dia corrente, então rotular a
    coleta com outra data quebraria a auditoria."""
    hoje = datetime.now(TZ).date()
    if not data_referencia:
        return hoje
    informada = date.fromisoformat(data_referencia)
    if informada != hoje:
        raise ValueError(
            f"data_referencia={informada} difere de hoje ({hoje}, America/Sao_Paulo): "
            "a coleta usa dados atuais e só pode ser rotulada com a data corrente"
        )
    return informada


@task(name="carregar-carteira", cache_policy=NO_CACHE)
def carregar_carteira(caminho: str) -> dict:
    conteudo = Path(caminho).read_bytes()
    apolices = ler_carteira(conteudo)
    return {
        "arquivo": caminho,
        "sha256": hashlib.sha256(conteudo).hexdigest(),
        "conteudo": conteudo.decode("utf-8-sig"),
        "apolices": apolices,
    }


@task(name="capturar-open-meteo", task_run_name="open-meteo-{municipio[municipio_id]}", **RETRIES)
def capturar_open_meteo(municipio: dict, data_ref: str) -> dict:
    dados = consultar_open_meteo(
        municipio["latitude"], municipio["longitude"], date.fromisoformat(data_ref)
    )
    dados["coletado_em"] = datetime.now(TZ).isoformat()
    return dados


@task(name="capturar-openweathermap", task_run_name="owm-{municipio[municipio_id]}", **RETRIES)
def capturar_openweathermap(municipio: dict) -> dict:
    # Global concurrency limit com slot decay (plano free: 60 chamadas/min).
    # strict=False: se o limite não existir, segue sem bloquear.
    rate_limit(RATE_LIMIT_OWM, strict=False)
    dados = consultar_openweathermap(municipio["latitude"], municipio["longitude"], _owm_api_key())
    dados["coletado_em"] = datetime.now(TZ).isoformat()
    return dados


@task(name="persistir-coleta", retries=3, retry_delay_seconds=[5, 15, 30], cache_policy=NO_CACHE)
def persistir_coleta(documento: dict, carteira_csv: str, oficial: bool) -> list[str]:
    data_ref = documento["data_referencia"]
    base = armazenamento.dir_coleta(data_ref)
    destinos = [f"{base}/execucoes/{documento['flow_run_id']}"]
    if oficial:
        destinos.append(base)
    gravados = []
    for destino in destinos:
        gravados.append(armazenamento.gravar_json(f"{destino}/coleta.json", documento))
        gravados.append(
            armazenamento.gravar_bytes(f"{destino}/carteira.csv", carteira_csv.encode("utf-8"))
        )
    return gravados


def _resultado(futuro, fonte: str, erros: list[str]):
    estado = futuro.state
    if estado.is_completed():
        return futuro.result()
    erros.append(f"{fonte}: {estado.message or estado.name}")
    return None


def consolidar(municipios: list[dict], futuros_om, futuros_owm, limiar_temp_c: float) -> list[dict]:
    registros = []
    for municipio, f_om, f_owm in zip(municipios, futuros_om, futuros_owm):
        erros: list[str] = []
        om = _resultado(f_om, "Open-Meteo", erros)
        owm = _resultado(f_owm, "OpenWeatherMap", erros)
        registro = {
            **municipio,
            "status": OK,
            "motivo": "",
            "chuva_30d_mm": om["chuva_30d_mm"] if om else None,
            "previsao_7d_mm": om["previsao_7d_mm"] if om else None,
            "temperatura_open_meteo_c": om["temperatura_c"] if om else None,
            "temperatura_owm_c": owm["temperatura_c"] if owm else None,
            "diferenca_temperatura_c": None,
            "serie_diaria_mm": om["serie_diaria_mm"] if om else None,
            "coletado_em": {
                "open_meteo": om["coletado_em"] if om else None,
                "openweathermap": owm["coletado_em"] if owm else None,
            },
            # resposta integral das APIs: prova do dado usado na decisão
            "bruto": {
                "open_meteo": om["bruto"] if om else None,
                "openweathermap": owm["bruto"] if owm else None,
            },
        }
        if erros:
            registro.update(status=FALHA, motivo="; ".join(erros))
        else:
            diferenca = round(abs(om["temperatura_c"] - owm["temperatura_c"]), 2)
            registro["diferenca_temperatura_c"] = diferenca
            if municipio_suspeito(om["temperatura_c"], owm["temperatura_c"], limiar_temp_c):
                registro.update(
                    status=SUSPEITO,
                    motivo=f"temperaturas divergem {diferenca} °C (> {limiar_temp_c} °C)",
                )
        registros.append(registro)
    return registros


def _artefatos(documento: dict) -> None:
    linhas = [
        {
            "municipio": r["nome"],
            "status": r["status"],
            "chuva_30d_mm": r["chuva_30d_mm"],
            "previsao_7d_mm": r["previsao_7d_mm"],
            "temp_open_meteo": r["temperatura_open_meteo_c"],
            "temp_owm": r["temperatura_owm_c"],
            "motivo": r["motivo"],
        }
        for r in documento["municipios"]
    ]
    create_table_artifact(
        key="coleta-municipios",
        table=linhas,
        description=f"Coleta climática {documento['data_referencia']}",
    )
    r = documento["resumo"]
    create_markdown_artifact(
        key="coleta-resumo",
        markdown=(
            f"## Coleta {documento['data_referencia']} — {documento['status_coleta']}\n\n"
            f"| total | ok | suspeitos | falhas | % falha |\n|---|---|---|---|---|\n"
            f"| {r['total']} | {r['ok']} | {r['suspeitos']} | {r['falhas']} | {r['percentual_falha']:.1%} |\n"
        ),
    )


def _nome_execucao() -> str:
    informada = flow_run.parameters.get("data_referencia")
    return f"coleta-{informada or datetime.now(TZ).date().isoformat()}"


@flow(
    name="coleta-climatica",
    flow_run_name=_nome_execucao,
    task_runner=ThreadPoolTaskRunner(max_workers=16),
)
def coleta_climatica(
    caminho_carteira: str = "data/carteira.csv",
    data_referencia: str | None = None,
    limiar_temperatura_c: float = LIMIAR_DIFERENCA_TEMPERATURA_C,
    limiar_falha: float = LIMIAR_FALHA_MUNICIPIOS,
) -> dict:
    logger = get_run_logger()
    inicio = datetime.now(TZ)
    data_ref = resolver_data_referencia(data_referencia).isoformat()

    carteira = carregar_carteira(caminho_carteira)
    municipios = municipios_unicos(carteira["apolices"])
    logger.info(
        "Data %s: %d apólices em %d municípios", data_ref, len(carteira["apolices"]), len(municipios)
    )

    # Fan-out: uma task por município e por fonte, paralelizadas pelo task runner
    futuros_om = capturar_open_meteo.map(municipios, unmapped(data_ref))
    futuros_owm = capturar_openweathermap.map(municipios)
    wait(list(futuros_om) + list(futuros_owm))

    registros = consolidar(municipios, futuros_om, futuros_owm, limiar_temperatura_c)
    falhas = [r for r in registros if r["status"] == FALHA]
    suspeitos = [r for r in registros if r["status"] == SUSPEITO]
    for r in falhas:
        logger.warning("Município com falha: %s — %s", r["nome"], r["motivo"])
    for r in suspeitos:
        logger.warning("Município suspeito: %s — %s", r["nome"], r["motivo"])

    total = len(registros)
    falhou = coleta_deve_falhar(len(falhas), total, limiar_falha)
    documento = {
        "data_referencia": data_ref,
        "flow_run_id": str(flow_run.id),
        "status_coleta": "falha" if falhou else "sucesso",
        "inicio": inicio.isoformat(),
        "fim": datetime.now(TZ).isoformat(),
        "parametros": {
            "limiar_temperatura_c": limiar_temperatura_c,
            "limiar_falha": limiar_falha,
        },
        "carteira": {
            "arquivo": carteira["arquivo"],
            "sha256": carteira["sha256"],
            "apolices": carteira["apolices"],
        },
        "resumo": {
            "total": total,
            "ok": total - len(falhas) - len(suspeitos),
            "suspeitos": len(suspeitos),
            "falhas": len(falhas),
            "percentual_falha": len(falhas) / total if total else 1.0,
            "municipios_com_falha": [r["nome"] for r in falhas],
            "municipios_suspeitos": [r["nome"] for r in suspeitos],
        },
        "municipios": registros,
    }

    # Toda execução fica gravada; só a bem-sucedida vira a versão oficial do dia
    gravados = persistir_coleta(documento, carteira["conteudo"], oficial=not falhou)
    logger.info("Coleta gravada em: %s", gravados)
    _artefatos(documento)

    if falhou:
        raise ColetaComFalha(
            f"{len(falhas)}/{total} municípios falharam "
            f"({documento['resumo']['percentual_falha']:.0%} > {limiar_falha:.0%}): "
            "falha sistêmica (API fora do ar ou chave inválida?)"
        )

    # Último passo: só é alcançado com a coleta bem-sucedida e gravada.
    # O payload leva apenas a data; a indenização lê o resto do armazenamento.
    emit_event(
        event=EVENTO_COLETA_CONCLUIDA,
        resource={
            "prefect.resource.id": f"{RECURSO_COLETA_PREFIXO}.{data_ref}",
            "prefect.resource.name": f"coleta {data_ref}",
        },
        payload={"data_referencia": data_ref},
    )
    logger.info("Evento %s emitido para %s", EVENTO_COLETA_CONCLUIDA, data_ref)
    return {"data_referencia": data_ref, **documento["resumo"]}


if __name__ == "__main__":
    coleta_climatica()
