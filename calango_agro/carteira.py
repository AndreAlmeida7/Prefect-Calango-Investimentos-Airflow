"""Leitura e validação da carteira de apólices (carteira.csv)."""

from __future__ import annotations

import csv
import io
import re
import unicodedata
from decimal import Decimal, InvalidOperation

CAMPOS = (
    "apolice_id",
    "municipio",
    "latitude",
    "longitude",
    "cultura",
    "limite_chuva_mm",
    "valor_segurado",
    "fator_indenizacao",
)


class CarteiraInvalida(ValueError):
    pass


def slug(texto: str) -> str:
    sem_acento = (
        unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode("ascii")
    )
    return re.sub(r"[^a-z0-9]+", "_", sem_acento.lower()).strip("_")


def _campo_canonico(cabecalho: str) -> str | None:
    """Mapeia o cabeçalho do CSV para o nome canônico, tolerando variações
    ("Município", "limite de chuva (mm)", "valor_segurado_rs", "lat"...)."""
    s = slug(cabecalho)
    if "apolice" in s or s in {"id", "codigo", "cod"}:
        return "apolice_id"
    if "munic" in s or s == "cidade":
        return "municipio"
    if s.startswith("lat"):
        return "latitude"
    if s.startswith(("lon", "lng")):
        return "longitude"
    if s in {"uf", "estado"}:
        return "uf"
    if "cultura" in s:
        return "cultura"
    if "limite" in s:
        return "limite_chuva_mm"
    if "valor" in s:
        return "valor_segurado"
    if "fator" in s:
        return "fator_indenizacao"
    return None


def _decimal(valor: str, campo: str, linha: int) -> Decimal:
    s = (valor or "").strip().replace("R$", "").replace(" ", "")
    if "," in s and "." in s:  # 1.234,56
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:  # 0,5
        s = s.replace(",", ".")
    try:
        return Decimal(s)
    except InvalidOperation:
        raise CarteiraInvalida(f"linha {linha}: '{campo}' inválido ({valor!r})") from None


def ler_carteira(conteudo: bytes) -> list[dict]:
    """Converte os bytes do CSV em apólices validadas (valores monetários em str
    decimal para serem serializáveis em JSON sem perda de precisão)."""
    texto = conteudo.decode("utf-8-sig")
    try:
        dialeto = csv.Sniffer().sniff(texto.splitlines()[0], delimiters=",;\t")
    except (csv.Error, IndexError):
        dialeto = csv.excel
    leitor = csv.DictReader(io.StringIO(texto), dialect=dialeto)

    mapa = {h: _campo_canonico(h) for h in (leitor.fieldnames or [])}
    presentes = set(mapa.values())
    faltando = [c for c in CAMPOS if c != "apolice_id" and c not in presentes]
    if faltando:
        raise CarteiraInvalida(f"colunas ausentes na carteira: {faltando}")

    apolices: list[dict] = []
    ids: set[str] = set()
    for n, bruta in enumerate(leitor, start=2):
        linha = {mapa[k]: (v or "").strip() for k, v in bruta.items() if mapa.get(k)}
        if not any(linha.values()):
            continue
        apolice_id = linha.get("apolice_id") or f"AP-{n - 1:05d}"
        if apolice_id in ids:
            raise CarteiraInvalida(f"linha {n}: apólice duplicada {apolice_id}")
        ids.add(apolice_id)

        municipio = linha["municipio"]
        if not municipio:
            raise CarteiraInvalida(f"linha {n}: município vazio")
        uf = linha.get("uf", "").upper()
        lat = _decimal(linha["latitude"], "latitude", n)
        lon = _decimal(linha["longitude"], "longitude", n)
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise CarteiraInvalida(f"linha {n}: coordenadas fora da faixa")
        limite = _decimal(linha["limite_chuva_mm"], "limite_chuva_mm", n)
        valor = _decimal(linha["valor_segurado"], "valor_segurado", n)
        fator = _decimal(linha["fator_indenizacao"], "fator_indenizacao", n)
        if limite <= 0 or valor <= 0 or fator <= 0:
            raise CarteiraInvalida(f"linha {n}: limite/valor/fator devem ser > 0")

        apolices.append(
            {
                "apolice_id": apolice_id,
                "municipio": municipio,
                "uf": uf,
                # UF na chave: o mesmo nome de município existe em estados diferentes
                "municipio_id": slug(f"{municipio} {uf}"),
                "latitude": float(lat),
                "longitude": float(lon),
                "cultura": linha.get("cultura", ""),
                "limite_chuva_mm": str(limite),
                "valor_segurado": str(valor),
                "fator_indenizacao": str(fator),
            }
        )
    if not apolices:
        raise CarteiraInvalida("carteira vazia")
    return apolices


def municipios_unicos(apolices: list[dict]) -> list[dict]:
    """Um registro por município (cada município é consultado uma única vez,
    mesmo com várias apólices). Usa as coordenadas da primeira apólice."""
    vistos: dict[str, dict] = {}
    for a in apolices:
        m = vistos.setdefault(
            a["municipio_id"],
            {
                "municipio_id": a["municipio_id"],
                "nome": a["municipio"],
                "uf": a["uf"],
                "latitude": a["latitude"],
                "longitude": a["longitude"],
                "apolices": [],
            },
        )
        m["apolices"].append(a["apolice_id"])
    return list(vistos.values())
