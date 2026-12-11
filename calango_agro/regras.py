"""Regras de negócio puras (sem I/O), testáveis isoladamente."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

from calango_agro.config import (
    LIMIAR_DIFERENCA_TEMPERATURA_C,
    LIMIAR_FALHA_MUNICIPIOS,
    MARGEM_ALERTA,
    PREVISAO_MAXIMA_ALERTA_MM,
    VERSAO_REGRAS,
)

OK, SUSPEITO, FALHA = "ok", "suspeito", "falha"

INDENIZACAO = "indenizacao"
ALERTA = "alerta"
CONFERENCIA_MANUAL = "conferencia_manual"
SEM_ACAO = "sem_acao"


def municipio_suspeito(
    temp_open_meteo: float, temp_owm: float, limiar: float = LIMIAR_DIFERENCA_TEMPERATURA_C
) -> bool:
    return abs(temp_open_meteo - temp_owm) > limiar


def coleta_deve_falhar(falhas: int, total: int, limiar: float = LIMIAR_FALHA_MUNICIPIOS) -> bool:
    """Mais de `limiar` (20%) dos municípios com falha => problema sistêmico."""
    if total <= 0:
        return True
    return falhas / total > limiar


def decidir_apolice(
    apolice: dict,
    municipio: dict | None,
    margem_alerta: float = MARGEM_ALERTA,
    previsao_maxima_mm: float = PREVISAO_MAXIMA_ALERTA_MM,
) -> dict:
    """Decide uma apólice com base no registro do município coletado no dia.

    Ordem: conferência manual (município suspeito/falha/ausente) > indenização
    (acumulado < limite) > alerta (limite <= acumulado <= (1+margem)*limite e
    previsão 7d < previsao_maxima_mm) > sem ação.
    """
    limite = Decimal(apolice["limite_chuva_mm"])
    valor_segurado = Decimal(apolice["valor_segurado"])
    fator = Decimal(apolice["fator_indenizacao"])

    decisao = {
        "apolice_id": apolice["apolice_id"],
        "municipio": apolice["municipio"],
        "municipio_id": apolice["municipio_id"],
        "cultura": apolice.get("cultura", ""),
        "limite_chuva_mm": str(limite),
        "valor_segurado": str(valor_segurado),
        "fator_indenizacao": str(fator),
        "status_municipio": municipio["status"] if municipio else "ausente",
        "chuva_30d_mm": None,
        "previsao_7d_mm": None,
        "decisao": SEM_ACAO,
        "valor_indenizacao": "0.00",
        "motivo": "",
        "versao_regras": VERSAO_REGRAS,
    }

    if municipio is None:
        decisao.update(decisao=CONFERENCIA_MANUAL, motivo="município ausente na coleta do dia")
        return decisao
    if municipio["status"] != OK:
        decisao.update(
            decisao=CONFERENCIA_MANUAL,
            motivo=f"município {municipio['status']}: {municipio.get('motivo', '')}".strip(),
        )
        if municipio["status"] == SUSPEITO:  # dados existem; ficam visíveis ao conferente
            decisao.update(
                chuva_30d_mm=municipio["chuva_30d_mm"],
                previsao_7d_mm=municipio["previsao_7d_mm"],
            )
        return decisao

    acumulado = Decimal(str(municipio["chuva_30d_mm"]))
    previsao = Decimal(str(municipio["previsao_7d_mm"]))
    decisao.update(chuva_30d_mm=float(acumulado), previsao_7d_mm=float(previsao))

    teto_alerta = limite * (Decimal(1) + Decimal(str(margem_alerta)))
    if acumulado < limite:
        valor = (valor_segurado * fator).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        decisao.update(
            decisao=INDENIZACAO,
            valor_indenizacao=str(valor),
            motivo=f"acumulado {acumulado} mm < limite {limite} mm",
        )
    elif acumulado <= teto_alerta and previsao < Decimal(str(previsao_maxima_mm)):
        decisao.update(
            decisao=ALERTA,
            motivo=(
                f"acumulado {acumulado} mm entre limite {limite} e {teto_alerta} mm; "
                f"previsão 7d {previsao} mm < {previsao_maxima_mm} mm"
            ),
        )
    else:
        decisao["motivo"] = "fora das faixas de gatilho e alerta"
    return decisao
