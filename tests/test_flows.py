"""Testes ponta a ponta dos dois flows com HTTP simulado e Prefect efêmero."""

import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest
import requests
from prefect.blocks.system import Secret
from prefect.filesystems import LocalFileSystem
from prefect.testing.utilities import prefect_test_harness

from calango_agro import armazenamento, clientes
from calango_agro.config import TZ

RAIZ = Path(__file__).resolve().parents[1]
CARTEIRA = str(RAIZ / "carteira.csv")
CHAVE = "owm-chave-de-teste-NAO-PODE-VAZAR"


@pytest.fixture(scope="module", autouse=True)
def prefect_efemero():
    with prefect_test_harness():
        yield


@pytest.fixture()
def blocos(tmp_path):
    LocalFileSystem(basepath=str(tmp_path / "storage")).save("calango-testes", overwrite=True)
    Secret(value=CHAVE).save("owm-api-key", overwrite=True)
    armazenamento.limpar_cache()
    from flows import coleta

    coleta._owm_api_key.cache_clear()
    return tmp_path / "storage"


class _Resp:
    def __init__(self, status, corpo):
        self.status_code = status
        self._corpo = corpo

    def json(self):
        return self._corpo


def _http_falso(cenario: dict):
    """cenario: latitude -> {"chuva_dia": mm/dia passado, "prev_dia": mm/dia futuro,
    "temp_om", "temp_owm", "owm_erro": status|"rede", "om_erro": status}"""
    hoje = datetime.now(TZ).date()
    dias = [(hoje + timedelta(days=i)).isoformat() for i in range(-30, 7)]
    padrao = {"chuva_dia": 15.0, "prev_dia": 2.0, "temp_om": 25.0, "temp_owm": 25.5}

    def get(url, params, timeout):
        lat = params.get("latitude", params.get("lat"))
        c = {**padrao, **cenario.get(lat, {})}
        if "open-meteo" in url:
            if c.get("om_erro"):
                return _Resp(c["om_erro"], {"reason": "erro"})
            chuva = [c["chuva_dia"]] * 30 + [c["prev_dia"]] * 7
            return _Resp(200, {
                "daily": {"time": dias, "precipitation_sum": chuva},
                "current": {"time": f"{hoje}T06:00", "temperature_2m": c["temp_om"]},
            })
        assert params["appid"] == CHAVE and params["units"] == "metric"
        if c.get("owm_erro") == "rede":
            raise requests.ConnectionError(f"HTTPSConnectionPool url: /weather?appid={params['appid']}")
        if c.get("owm_erro"):
            return _Resp(c["owm_erro"], {"message": "erro"})
        return _Resp(200, {"main": {"temp": c["temp_owm"]}, "dt": 0})

    return get


@pytest.fixture()
def coleta_sem_espera(monkeypatch):
    from flows import coleta

    for nome in ("capturar_open_meteo", "capturar_openweathermap"):
        t = getattr(coleta, nome)
        monkeypatch.setattr(coleta, nome, t.with_options(retry_delay_seconds=0, retry_jitter_factor=None))
    eventos = []
    monkeypatch.setattr(coleta, "emit_event", lambda **kw: eventos.append(kw))
    coleta.eventos = eventos
    return coleta


def _sem_chave_nos_logs(flow_run_id: str) -> None:
    from prefect.client.orchestration import get_client
    from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId
    from prefect.logging.handlers import APILogWorker

    APILogWorker.drain_all(timeout=10)
    with get_client(sync_client=True) as client:
        logs = client.read_logs(log_filter=LogFilter(flow_run_id=LogFilterFlowRunId(any_=[flow_run_id])))
    assert logs, "nenhum log lido do servidor"
    assert any("Paracatu" in log.message for log in logs)
    assert not [log.message for log in logs if CHAVE in log.message]


LAT = {  # latitudes da carteira.csv fornecida
    "uberaba": -19.7472, "uberlandia": -18.9186, "unai": -16.3575, "paracatu": -17.2219,
    "montes_claros": -16.735, "janauba": -15.8025, "varginha": -21.5514, "lavras": -21.2453,
}


def test_coleta_com_sucesso_e_indenizacao(blocos, coleta_sem_espera, monkeypatch):
    cenario = {
        LAT["uberaba"]: {"chuva_dia": 2.0},                       # 60 mm: abaixo de qualquer limite
        LAT["uberlandia"]: {"temp_owm": 30.1},                    # diverge 5,1 °C -> suspeito
        LAT["unai"]: {"owm_erro": 503},                           # falha após retries
        LAT["paracatu"]: {"owm_erro": "rede"},                    # falha de rede com chave na msg
        LAT["montes_claros"]: {"chuva_dia": 200 / 30, "prev_dia": 0.5},  # 200 mm, prev 3,5
    }
    monkeypatch.setattr(clientes.requests, "get", _http_falso(cenario))
    coleta = coleta_sem_espera

    estado = coleta.coleta_climatica(caminho_carteira=CARTEIRA, return_state=True)
    assert estado.is_completed(), estado.message
    resumo = estado.result()
    assert resumo["total"] == 20 and resumo["falhas"] == 2 and resumo["suspeitos"] == 1
    assert len(coleta.eventos) == 1
    data_ref = coleta.eventos[0]["payload"]["data_referencia"]
    assert coleta.eventos[0]["payload"] == {"data_referencia": data_ref}

    oficial = blocos / f"coleta/dt={data_ref}/coleta.json"
    texto = oficial.read_text(encoding="utf-8")
    assert CHAVE not in texto
    doc = json.loads(texto)
    status = {m["municipio_id"]: m["status"] for m in doc["municipios"]}
    assert status["uberlandia_mg"] == "suspeito"
    assert status["unai_mg"] == "falha" and status["paracatu_mg"] == "falha"
    assert (blocos / f"coleta/dt={data_ref}/execucoes/{doc['flow_run_id']}/coleta.json").exists()
    assert "HTTP 503" in next(m["motivo"] for m in doc["municipios"] if m["municipio_id"] == "unai_mg")
    _sem_chave_nos_logs(doc["flow_run_id"])

    # Indenização: recebe só a data (como o trigger faria)
    from flows.indenizacao import indenizacao_diaria

    r = indenizacao_diaria(data_referencia=data_ref)
    decisoes = json.loads((blocos / f"indenizacao/dt={data_ref}/decisoes.json").read_text("utf-8"))
    por_mun = {}
    for d in decisoes["decisoes"]:
        por_mun.setdefault(d["municipio_id"], set()).add(d["decisao"])
    assert por_mun["uberaba_mg"] == {"indenizacao"}
    assert por_mun["uberlandia_mg"] == {"conferencia_manual"}
    assert por_mun["unai_mg"] == por_mun["paracatu_mg"] == {"conferencia_manual"}
    assert por_mun["montes_claros_mg"] == {"alerta", "sem_acao"}  # limites 185 e 150
    assert r["conferencia_manual"] == 6  # 3 municípios x 2 apólices
    assert decisoes["coleta_flow_run_id"] == doc["flow_run_id"]
    assert (blocos / f"indenizacao/dt={data_ref}/decisoes.csv").exists()

    # Montes Claros: 200 mm; alerta só para apólices com limite >= 200/1,2 (~166,7)
    apolices = {a["apolice_id"]: a for a in doc["carteira"]["apolices"]}
    for d in decisoes["decisoes"]:
        if d["municipio_id"] == "montes_claros_mg":
            limite = float(apolices[d["apolice_id"]]["limite_chuva_mm"])
            esperado = "alerta" if limite <= 200 <= 1.2 * limite else "sem_acao"
            assert d["decisao"] == esperado


def test_mais_de_20_porcento_de_falhas_derruba_a_coleta(blocos, coleta_sem_espera, monkeypatch):
    falhando = ["uberaba", "uberlandia", "unai", "paracatu", "montes_claros"]  # 5/20 = 25%
    cenario = {LAT[m]: {"owm_erro": 401} for m in falhando}
    monkeypatch.setattr(clientes.requests, "get", _http_falso(cenario))
    coleta = coleta_sem_espera

    estado = coleta.coleta_climatica(caminho_carteira=CARTEIRA, return_state=True)
    assert estado.is_failed()
    assert coleta.eventos == []  # indenização não é disparada
    data_ref = datetime.now(TZ).date().isoformat()
    assert not (blocos / f"coleta/dt={data_ref}/coleta.json").exists()
    execucoes = list((blocos / f"coleta/dt={data_ref}/execucoes").glob("*/coleta.json"))
    assert execucoes and json.loads(execucoes[0].read_text("utf-8"))["status_coleta"] == "falha"


def test_exatamente_20_porcento_nao_derruba(blocos, coleta_sem_espera, monkeypatch):
    falhando = ["uberaba", "uberlandia", "unai", "paracatu"]  # 4/20 = 20%
    monkeypatch.setattr(clientes.requests, "get", _http_falso({LAT[m]: {"om_erro": 500} for m in falhando}))
    estado = coleta_sem_espera.coleta_climatica(caminho_carteira=CARTEIRA, return_state=True)
    assert estado.is_completed()


def test_indenizacao_sem_coleta_oficial_falha(blocos):
    from flows.indenizacao import indenizacao_diaria

    estado = indenizacao_diaria(data_referencia="2020-01-01", return_state=True)
    assert estado.is_failed()


def test_data_referencia_diferente_de_hoje_e_recusada(blocos, coleta_sem_espera):
    estado = coleta_sem_espera.coleta_climatica(
        caminho_carteira=CARTEIRA, data_referencia="2020-01-01", return_state=True
    )
    assert estado.is_failed()
