import pytest

from calango_agro.regras import (
    ALERTA,
    CONFERENCIA_MANUAL,
    INDENIZACAO,
    SEM_ACAO,
    coleta_deve_falhar,
    decidir_apolice,
    municipio_suspeito,
)

APOLICE = {
    "apolice_id": "AP-1",
    "municipio": "Uberaba",
    "municipio_id": "uberaba",
    "cultura": "soja",
    "limite_chuva_mm": "150",
    "valor_segurado": "100000",
    "fator_indenizacao": "0.4",
}


def mun(chuva, previsao=10.0, status="ok"):
    return {"status": status, "motivo": "x", "chuva_30d_mm": chuva, "previsao_7d_mm": previsao}


@pytest.mark.parametrize("a,b,esperado", [(25, 28, False), (25, 28.01, True), (30, 26.5, True), (20, 20, False)])
def test_suspeito_limiar_estrito(a, b, esperado):
    assert municipio_suspeito(a, b, 3.0) is esperado


@pytest.mark.parametrize("falhas,total,esperado", [(4, 20, False), (5, 20, True), (0, 20, False), (0, 0, True)])
def test_limiar_de_falha_mais_de_20_porcento(falhas, total, esperado):
    assert coleta_deve_falhar(falhas, total, 0.20) is esperado


def test_indeniza_abaixo_do_limite():
    d = decidir_apolice(APOLICE, mun(149.9))
    assert d["decisao"] == INDENIZACAO
    assert d["valor_indenizacao"] == "40000.00"


def test_limite_exato_nao_indeniza_e_entra_em_alerta():
    d = decidir_apolice(APOLICE, mun(150.0, previsao=4.9))
    assert d["decisao"] == ALERTA


def test_alerta_no_teto_de_20_porcento():
    assert decidir_apolice(APOLICE, mun(180.0, previsao=0))["decisao"] == ALERTA
    assert decidir_apolice(APOLICE, mun(180.1, previsao=0))["decisao"] == SEM_ACAO


def test_sem_alerta_com_previsao_de_5mm_ou_mais():
    assert decidir_apolice(APOLICE, mun(160, previsao=5.0))["decisao"] == SEM_ACAO


@pytest.mark.parametrize("status", ["suspeito", "falha"])
def test_municipio_suspeito_ou_com_falha_vai_para_conferencia(status):
    d = decidir_apolice(APOLICE, mun(10.0, status=status))  # mesmo abaixo do limite
    assert d["decisao"] == CONFERENCIA_MANUAL
    assert d["valor_indenizacao"] == "0.00"


def test_municipio_ausente_vai_para_conferencia():
    assert decidir_apolice(APOLICE, None)["decisao"] == CONFERENCIA_MANUAL
