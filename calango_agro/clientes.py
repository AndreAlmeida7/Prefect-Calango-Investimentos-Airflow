"""Clientes HTTP das duas fontes climáticas.

Regra de segurança: nenhuma exceção que sai deste módulo carrega a URL da
requisição. As exceções do requests (raise_for_status, ConnectionError,
Timeout...) incluem a URL completa com a query string — e, na OpenWeatherMap,
a appid. Por isso o status é checado manualmente e o ErroAPI é levantado FORA
do bloco except, para que não exista __context__ apontando para a exceção
original (o traceback logado pelo Prefect mostraria a cadeia).
"""

from __future__ import annotations

import logging
from datetime import date

import requests

from calango_agro.config import DIAS_PASSADOS, DIAS_PREVISAO

# urllib3 em DEBUG loga a linha "GET /data/2.5/weather?...&appid=..."
logging.getLogger("urllib3").setLevel(logging.WARNING)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"
TIMEOUT = (5, 20)  # conexão, leitura


class ErroAPI(Exception):
    """Falha de API com mensagem sanitizada. `retentavel` orienta os retries."""

    def __init__(self, mensagem: str, retentavel: bool = True, status: int | None = None):
        super().__init__(mensagem)
        self.retentavel = retentavel
        self.status = status


class DadosInvalidos(ErroAPI):
    """Resposta chegou, mas o conteúdo não serve (nulos, série incompleta)."""

    def __init__(self, mensagem: str):
        super().__init__(mensagem, retentavel=False)


def _redigir(texto: str, segredo: str | None) -> str:
    return texto.replace(segredo, "***") if segredo else texto


def _get_json(url: str, params: dict, fonte: str, segredo: str | None = None) -> dict:
    erro: ErroAPI | None = None
    resposta = None
    try:
        resposta = requests.get(url, params=params, timeout=TIMEOUT)
    except requests.Timeout:
        erro = ErroAPI(f"{fonte}: timeout")
    except requests.RequestException as exc:
        erro = ErroAPI(f"{fonte}: falha de rede ({type(exc).__name__})")
    if erro:
        raise erro

    if resposta.status_code >= 400:
        detalhe = ""
        try:  # corpo de erro das APIs é curto e não contém a chave; redige por garantia
            corpo = resposta.json()
            detalhe = str(corpo.get("message") or corpo.get("reason") or "")[:200]
        except ValueError:
            pass
        retentavel = resposta.status_code == 429 or resposta.status_code >= 500
        mensagem = f"{fonte}: HTTP {resposta.status_code}"
        if detalhe:
            mensagem += f" - {_redigir(detalhe, segredo)}"
        raise ErroAPI(mensagem, retentavel=retentavel, status=resposta.status_code)

    try:
        return resposta.json()
    except ValueError:
        pass
    raise ErroAPI(f"{fonte}: resposta não é JSON")


def consultar_open_meteo(latitude: float, longitude: float, data_ref: date) -> dict:
    """Chuva acumulada dos 30 dias anteriores a data_ref, chuva prevista de
    data_ref até +6 dias (7 dias) e temperatura atual."""
    bruto = _get_json(
        OPEN_METEO_URL,
        {
            "latitude": latitude,
            "longitude": longitude,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "past_days": DIAS_PASSADOS,
            "forecast_days": DIAS_PREVISAO,
            "timezone": "America/Sao_Paulo",
        },
        "Open-Meteo",
    )
    try:
        dias = bruto["daily"]["time"]
        chuva = bruto["daily"]["precipitation_sum"]
        temperatura = bruto["current"]["temperature_2m"]
    except (KeyError, TypeError):
        raise DadosInvalidos("Open-Meteo: resposta sem daily/current") from None

    hoje = data_ref.isoformat()
    passado = [(d, v) for d, v in zip(dias, chuva) if d < hoje]
    futuro = [(d, v) for d, v in zip(dias, chuva) if d >= hoje]

    if len(passado) != DIAS_PASSADOS or len(futuro) != DIAS_PREVISAO:
        raise DadosInvalidos(
            f"Open-Meteo: série com {len(passado)} dias passados e {len(futuro)} "
            f"de previsão (esperado {DIAS_PASSADOS}/{DIAS_PREVISAO}); "
            f"primeiro dia de previsão={futuro[0][0] if futuro else None}, data_ref={hoje}"
        )
    nulos = [d for d, v in passado + futuro if v is None]
    if nulos:
        raise DadosInvalidos(f"Open-Meteo: precipitação nula em {len(nulos)} dia(s): {nulos[:5]}")
    if temperatura is None:
        raise DadosInvalidos("Open-Meteo: temperatura atual nula")

    return {
        "chuva_30d_mm": round(sum(v for _, v in passado), 2),
        "previsao_7d_mm": round(sum(v for _, v in futuro), 2),
        "temperatura_c": float(temperatura),
        "temperatura_horario": bruto["current"].get("time"),
        "serie_diaria_mm": [{"data": d, "mm": v} for d, v in passado + futuro],
        "bruto": bruto,
    }


def consultar_openweathermap(latitude: float, longitude: float, api_key: str) -> dict:
    bruto = _get_json(
        OWM_URL,
        {"lat": latitude, "lon": longitude, "appid": api_key, "units": "metric"},
        "OpenWeatherMap",
        segredo=api_key,
    )
    try:
        temperatura = float(bruto["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise DadosInvalidos("OpenWeatherMap: resposta sem main.temp") from None
    return {"temperatura_c": temperatura, "dt_unix": bruto.get("dt"), "bruto": bruto}
