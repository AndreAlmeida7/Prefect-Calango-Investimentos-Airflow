"""Constantes compartilhadas entre os flows.

Nomes de blocos e limites ficam aqui (e não em Variables do Prefect) porque são
estáveis e pequenos; dados operacionais nunca trafegam por Variables (limite de
5.000 caracteres).
"""

import os
from zoneinfo import ZoneInfo

TZ = ZoneInfo("America/Sao_Paulo")

# Blocos do Prefect (criados por scripts/setup_prefect.py)
BLOCO_OWM_API_KEY = os.getenv("CALANGO_OWM_SECRET_BLOCK", "owm-api-key")
# Formato "<tipo-do-bloco>/<nome>": qualquer bloco WritableFileSystem serve
# (s3-bucket em produção/lab, local-file-system nos testes).
BLOCO_ARMAZENAMENTO = os.getenv(
    "CALANGO_STORAGE_BLOCK", "s3-bucket/calango-armazenamento"
)

# Global concurrency limit com slot decay (rate limit da OpenWeatherMap)
RATE_LIMIT_OWM = "openweathermap-api"

# Evento emitido pela coleta ao terminar com sucesso; dispara a indenização
EVENTO_COLETA_CONCLUIDA = "calango.agro.coleta.concluida"
RECURSO_COLETA_PREFIXO = "calango.agro.coleta"

# Parâmetros de negócio (defaults; os flows aceitam override por parâmetro)
LIMIAR_DIFERENCA_TEMPERATURA_C = 3.0
LIMIAR_FALHA_MUNICIPIOS = 0.20
MARGEM_ALERTA = 0.20
PREVISAO_MAXIMA_ALERTA_MM = 5.0
DIAS_PASSADOS = 30
DIAS_PREVISAO = 7

VERSAO_REGRAS = "v1"
