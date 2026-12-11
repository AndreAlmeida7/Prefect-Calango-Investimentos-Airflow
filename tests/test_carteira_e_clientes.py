from datetime import date, timedelta
from pathlib import Path

import pytest
import requests

from calango_agro import clientes
from calango_agro.carteira import CarteiraInvalida, ler_carteira, municipios_unicos

RAIZ = Path(__file__).resolve().parents[1]
CHAVE = "chave-super-secreta-123"


def test_carteira_fornecida_um_registro_por_municipio():
    apolices = ler_carteira((RAIZ / "carteira.csv").read_bytes())
    municipios = municipios_unicos(apolices)
    assert len(apolices) == 40
    assert len(municipios) == 20
    assert sum(len(m["apolices"]) for m in municipios) == 40
    assert all(len(m["apolices"]) == 2 for m in municipios)
    assert {a["uf"] for a in apolices} == {"MG"}
    assert apolices[0]["apolice_id"] == "AGR-0001" and apolices[0]["fator_indenizacao"] == "0.4"


def test_carteira_aceita_cabecalho_em_portugues_e_ponto_e_virgula():
    csv = (
        "Município;Latitude;Longitude;Cultura;Limite de chuva (mm);Valor segurado (R$);Fator\n"
        "Lavras;-21,2453;-44,9997;café;150;1.200.000,50;0,5\n"
    ).encode()
    [a] = ler_carteira(csv)
    assert a["municipio_id"] == "lavras"  # sem coluna UF
    assert a["valor_segurado"] == "1200000.50"
    assert a["fator_indenizacao"] == "0.5"


def test_carteira_sem_coluna_obrigatoria():
    with pytest.raises(CarteiraInvalida):
        ler_carteira(b"municipio,latitude,longitude\nX,1,2\n")


class _Resp:
    def __init__(self, status, corpo):
        self.status_code = status
        self._corpo = corpo

    def json(self):
        return self._corpo


def test_erro_de_rede_nao_expoe_url_nem_chave(monkeypatch):
    def falha(url, params, timeout):
        raise requests.ConnectionError(f"Max retries exceeded with url: /weather?appid={params['appid']}")

    monkeypatch.setattr(clientes.requests, "get", falha)
    with pytest.raises(clientes.ErroAPI) as exc:
        clientes.consultar_openweathermap(-19.0, -47.0, CHAVE)
    assert CHAVE not in str(exc.value)
    assert exc.value.__context__ is None and exc.value.__cause__ is None


def test_http_401_nao_retentavel_e_sem_chave(monkeypatch):
    monkeypatch.setattr(
        clientes.requests, "get",
        lambda url, params, timeout: _Resp(401, {"cod": 401, "message": f"Invalid API key {CHAVE}"}),
    )
    with pytest.raises(clientes.ErroAPI) as exc:
        clientes.consultar_openweathermap(-19.0, -47.0, CHAVE)
    assert exc.value.retentavel is False
    assert "HTTP 401" in str(exc.value) and CHAVE not in str(exc.value)


def test_open_meteo_soma_30_passados_e_7_de_previsao(monkeypatch):
    hoje = date(2026, 12, 10)
    dias = [(hoje + timedelta(days=i)).isoformat() for i in range(-30, 7)]
    chuva = [1.0] * 30 + [0.5] * 7
    corpo = {"daily": {"time": dias, "precipitation_sum": chuva}, "current": {"temperature_2m": 24.3, "time": "x"}}
    monkeypatch.setattr(clientes.requests, "get", lambda url, params, timeout: _Resp(200, corpo))
    r = clientes.consultar_open_meteo(-19.0, -47.0, hoje)
    assert r["chuva_30d_mm"] == 30.0
    assert r["previsao_7d_mm"] == 3.5
    assert r["temperatura_c"] == 24.3


def test_open_meteo_com_nulo_e_dado_invalido(monkeypatch):
    hoje = date(2026, 12, 10)
    dias = [(hoje + timedelta(days=i)).isoformat() for i in range(-30, 7)]
    chuva = [1.0] * 36 + [None]
    corpo = {"daily": {"time": dias, "precipitation_sum": chuva}, "current": {"temperature_2m": 24.3}}
    monkeypatch.setattr(clientes.requests, "get", lambda url, params, timeout: _Resp(200, corpo))
    with pytest.raises(clientes.DadosInvalidos):
        clientes.consultar_open_meteo(-19.0, -47.0, hoje)
