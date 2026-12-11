# Calango Agro — monitoramento climático no Prefect

Pipeline do seguro paramétrico da Calango Agro: coleta diária de chuva e temperatura por
município da carteira (Open-Meteo + OpenWeatherMap), conferência entre as fontes e cálculo
de indenizações, alertas e lista de conferência manual.

## Arquitetura

```
                 06:00 America/Sao_Paulo
                          │
┌─────────────────────────▼──────────────────────────┐
│ coleta-climatica  (deployment coleta-diaria)       │
│  carregar-carteira ─► municípios únicos            │
│  capturar-open-meteo.map(municípios)   ┐ paralelo, │
│  capturar-openweathermap.map(municípios)┘ retries   │
│  consolidar: ok | suspeito (>3 °C) | falha         │
│  persistir-coleta ─► MinIO coleta/dt=AAAA-MM-DD/   │
│  >20% falhas? ─► raise (Failed, sem evento)        │
│  emit_event calango.agro.coleta.concluida          │
│             payload {"data_referencia"}            │
└─────────────────────────┬──────────────────────────┘
                          │ trigger de deployment (automation)
┌─────────────────────────▼──────────────────────────┐
│ indenizacao-diaria (sem schedule)                  │
│  carregar-coleta-oficial(data) ◄─ MinIO            │
│  decidir-apolices: indenização | alerta |          │
│                    conferência manual | sem ação   │
│  persistir-decisoes ─► MinIO indenizacao/dt=.../   │
└────────────────────────────────────────────────────┘
```

Infraestrutura (`docker-compose.yml`): Prefect server 3.7.6 + Postgres, MinIO
(armazenamento S3 compartilhado, com versionamento) e 2 réplicas de worker num work pool
`process`, com o código dos flows dentro da imagem.

## Como cada requisito é atendido

| Requisito | Implementação |
|---|---|
| Chuva 30 dias anteriores + previsão de hoje a +6 | `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `timezone=America/Sao_Paulo`; separação por data (`< hoje` / `>= hoje`), validação de 30+7 dias sem nulos (`calango_agro/clientes.py`) |
| Temperatura atual nas duas fontes | `current=temperature_2m` (Open-Meteo) e `main.temp` com `units=metric` (OWM) |
| Paralelismo | `.map()` sobre os municípios com `ThreadPoolTaskRunner(max_workers=16)`, sem threads escritas à mão |
| Um município, uma consulta | `municipios_unicos()` agrupa as apólices por município antes do fan-out |
| Retries | `retries=3`, backoff `[5, 20, 60]s` com jitter; `retry_condition_fn` não insiste em 401/404 nem em dado inválido |
| Suspeito > 3 °C | `regras.municipio_suspeito` (limiar estrito, parâmetro `limiar_temperatura_c`) |
| Falha isolada / > 20% derruba | cada município tem suas tasks; falhas são registradas (log, `coleta.json`, artifact). `falhas/total > 0,20` ⇒ `ColetaComFalha` ⇒ flow `Failed` |
| Indenização só após sucesso | o evento é o último passo da coleta e só é emitido se ela passou do teste de 20% e já gravou a versão oficial. Trigger declarado no `prefect.yaml` |
| Pipelines não se chamam / dados pequenos | nada de `run_deployment`; trafega só `{"data_referencia": "AAAA-MM-DD"}` no payload do evento |
| Indenização | `acumulado < limite` ⇒ `valor_segurado × fator` (Decimal, 2 casas) |
| Alerta | `limite ≤ acumulado ≤ 1,2 × limite` e previsão 7d `< 5 mm` |
| Conferência manual | município suspeito, com falha ou ausente ⇒ sem indenização e sem alerta |
| Auditoria por data, acessível a qualquer worker | MinIO (bucket `calango-agro`, versionado) via bloco `S3Bucket`; ver layout abaixo |
| Variables ≤ 5.000 caracteres | nenhum dado operacional passa por Variables; carteira e resultados ficam no armazenamento |
| API key em Secret Block | `owm-api-key`, carregada dentro da task; nunca é parâmetro, nunca vai para logs ou arquivos |
| `raise_for_status()` expõe a URL | não é usado: status checado manualmente; `ErroAPI` levantado **fora** do `except` (sem `__context__` com a URL); urllib3 travado em WARNING; corpo de erro redigido |
| 06:00 America/Sao_Paulo | `schedules: cron "0 6 * * *", timezone America/Sao_Paulo` |
| Indenização sem agendamento | deployment sem `schedules`, só `triggers` |
| Rate limit OWM (free: 60/min) | global concurrency limit `openweathermap-api` com slot decay (50/min), via `rate_limit()` |

## Layout do armazenamento (auditoria)

```
calango-agro/
  coleta/dt=2026-12-10/coleta.json            versão oficial (só coleta bem-sucedida)
  coleta/dt=2026-12-10/carteira.csv           carteira exata usada no dia
  coleta/dt=2026-12-10/execucoes/<run_id>/    toda execução, inclusive as que falharam
  indenizacao/dt=2026-12-10/decisoes.json     decisão por apólice + parâmetros + versão da regra
  indenizacao/dt=2026-12-10/decisoes.csv      mesma lista para o financeiro (;, UTF-8)
  indenizacao/dt=2026-12-10/execucoes/<run_id>/
```

`coleta.json` guarda, por município: status, motivo, chuva 30d, previsão 7d, as duas
temperaturas, a série diária e a **resposta integral das duas APIs**, além do hash SHA-256
da carteira e dos limiares usados. `decisoes.json` aponta para o `flow_run_id` da coleta que
usou. Com isso dá pra responder a uma contestação com o dado exato do dia.

## Subir o ambiente

```powershell
copy .env.example .env          # troque as senhas
docker compose up -d --build
docker compose run --rm setup   # pede a API key da OWM (não aparece na tela)
```

O `setup` é idempotente. Ele cria o work pool, o rate limit, o Secret Block, os blocos
MinIO/S3 e registra os dois deployments (`prefect deploy --all`). Para trocar a chave, rode
de novo e responda `s`.

- UI do Prefect: http://localhost:4200
- Console do MinIO: http://localhost:9001 (credenciais do `.env`)

Rodar sem esperar as 06:00:

```powershell
docker compose exec worker prefect deployment run "coleta-climatica/coleta-diaria"
```

A indenização dispara sozinha ao fim da coleta. Para reprocessar a indenização de um dia que
já tem coleta oficial:

```powershell
docker compose exec worker prefect deployment run "indenizacao-diaria/indenizacao-diaria" -p data_referencia=2026-12-10
```

Depois de alterar o código: `docker compose up -d --build worker` e `docker compose run --rm setup`.

## Carteira

A pipeline usa o `carteira.csv` fornecido, na raiz do projeto: 40 apólices em 20 municípios
de MG. O arquivo vai para dentro da imagem dos workers, e o deployment o lê pelo parâmetro
`caminho_carteira` (padrão `carteira.csv`). A cada coleta, uma cópia do arquivo e o hash
SHA-256 dele são gravados junto com o resultado do dia. Cada município é identificado por
município + UF.

## Testes

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest -q
```

Os testes rodam com Prefect efêmero, HTTP simulado e um bloco `LocalFileSystem` no lugar do
MinIO. Cobrem as regras (limites exatos de 3 °C, 20% e 1,2×), a coleta ponta a ponta, a
derrubada com mais de 20% de falhas (sem evento e sem versão oficial), a indenização lendo a
coleta gravada e a ausência da chave nos arquivos e nos logs do servidor.

## Decisões de projeto

- **Coleta sempre de "hoje"**: as APIs devolvem temperatura atual e janelas relativas ao dia
  corrente, então `data_referencia` diferente de hoje é recusada, para não rotular dado com a
  data errada.
- **Município com falha numa das fontes conta como falha**: sem as duas temperaturas não dá
  pra validar o dado, e ele entra no cálculo dos 20%.
- **Série com nulo ou incompleta = falha, sem retry**: protege contra o caso "estação com
  defeito".
- **Execução que falha também é gravada** (em `execucoes/`), mas não substitui a versão
  oficial do dia.
