# Calango Agro — monitoramento climático no Prefect

Pipeline do seguro paramétrico da Calango Agro. Todo dia ela coleta chuva e temperatura de
cada município da carteira em duas fontes independentes (Open-Meteo e OpenWeatherMap),
confere uma com a outra e calcula as indenizações, os alertas e a lista de conferência manual.

O pipeline substitui o script do piloto, que rodava no notebook de um analista. Ele foi
desenhado para crescer de 20 para 400 municípios sem depender de uma única máquina.

## Estrutura do repositório

```
├── carteira.csv              carteira de apólices fornecida (40 apólices, 20 municípios de MG)
├── flows/
│   ├── coleta.py             flow coleta-climatica (agendado 06:00 America/Sao_Paulo)
│   └── indenizacao.py        flow indenizacao-diaria (disparado por evento)
├── calango_agro/
│   ├── carteira.py           leitura/validação da carteira, municípios únicos
│   ├── clientes.py           clientes Open-Meteo e OpenWeatherMap (erros sem URL/chave)
│   ├── regras.py             regras puras: suspeito, limiar de falha, decisão por apólice
│   ├── armazenamento.py      gravação/leitura no armazenamento compartilhado
│   └── config.py             nomes de blocos, limiares, evento
├── scripts/
│   ├── deploy.py             script de deploy: setup + prefect deploy --all
│   └── setup_prefect.py      work pool, Secret Block, bloco de armazenamento, rate limit
├── prefect.yaml              deployments, agendamento e trigger (automation)
├── Dockerfile                imagem dos workers, com o código dos flows dentro
├── docker-compose.yml        Prefect server + Postgres, workers, volume de auditoria, setup
├── docker/nginx-auditoria.conf  navegação somente leitura dos resultados (porta 8080)
├── tests/                    testes automatizados (pytest)
└── evidencias.pdf            prints da execução
```

## Como subir o ambiente e executar

Pré-requisitos: Docker Desktop e uma API key da OpenWeatherMap (plano free). Chave recém-criada
pode levar até 2 horas para ser ativada.

```powershell
# 1. Configuração (senha do Postgres; a API key NÃO vai aqui)
copy .env.example .env

# 2. Sobe server + Postgres, 2 workers e o navegador de auditoria
docker compose up -d --build
docker compose ps

# 3. Deploy: cria work pool, Secret Block (pede a API key sem exibi-la),
#    blocos de armazenamento, rate limit e registra os deployments
docker compose run --rm setup
```

- UI do Prefect: http://localhost:4200
- Resultados gravados (somente leitura): http://localhost:8080

A coleta roda sozinha todo dia às 06:00 (America/Sao_Paulo), e a indenização dispara sozinha
quando a coleta termina com sucesso. Para executar na hora:

```powershell
docker compose exec worker prefect deployment run "coleta-climatica/coleta-diaria"
```

Outras operações:

```powershell
# reprocessar a indenização de um dia que já tem coleta oficial
docker compose exec worker prefect deployment run "indenizacao-diaria/indenizacao-diaria" -p data_referencia=2026-12-14

# trocar a API key (responda "s" quando perguntar)
docker compose run --rm setup

# aplicar mudanças de código
docker compose up -d --build worker; docker compose run --rm setup

# parar / parar e apagar os dados
docker compose down
docker compose down -v
```

Testes automatizados (sem Docker, com HTTP simulado):

```powershell
py -3.12 -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest -q
```

## Arquitetura

```
                 06:00 America/Sao_Paulo (schedule do deployment)
                          │
┌─────────────────────────▼───────────────────────────────┐
│ coleta-climatica                                         │
│  carregar-carteira ─► 40 apólices ─► 20 municípios únicos│
│  capturar-open-meteo.map(municípios)     ┐ paralelo,     │
│  capturar-openweathermap.map(municípios) ┘ com retries   │
│  consolidar: ok | suspeito (>3 °C) | falha               │
│  persistir-coleta ─► volume coleta/dt=AAAA-MM-DD/        │
│  > 20% de falhas? ─► raise ─► Failed (sem evento)        │
│  emit_event calango.agro.coleta.concluida                │
│             payload {"data_referencia": "AAAA-MM-DD"}    │
└─────────────────────────┬───────────────────────────────┘
                          │ Automation (trigger do deployment)
┌─────────────────────────▼───────────────────────────────┐
│ indenizacao-diaria (sem schedule)                        │
│  carregar-coleta-oficial(data) ◄─ volume compartilhado   │
│  decidir-apolices: indenização | alerta |                │
│                    conferência manual | sem ação         │
│  persistir-decisoes ─► volume indenizacao/dt=AAAA-MM-DD/ │
└──────────────────────────────────────────────────────────┘
```

| Componente | Papel |
|---|---|
| `prefect-server` + `postgres` | orquestração, agendamento, automations, histórico de runs e logs |
| `worker` (2 réplicas, work pool `calango-pool`, tipo process) | executa os flows; o código está na imagem |
| volume `calango-dados` (`/data/calango`) | armazenamento compartilhado dos resultados diários, montado em todos os workers: qualquer worker lê e grava |
| `auditoria` (nginx, somente leitura) | navegação pelos arquivos gravados em http://localhost:8080 |
| Secret Block `owm-api-key` | API key da OpenWeatherMap, criptografada no server |
| Bloco `calango-armazenamento` (LocalFileSystem) | aponta para `/data/calango`; os flows só conhecem o nome do bloco |
| Global concurrency limit `openweathermap-api` | rate limit de 50 chamadas/min (o plano free aceita 60) |
| Automation `indenizacao-diaria__automation_1` | escuta o evento da coleta e dispara a indenização passando só a data |

Regras de decisão por apólice, aplicadas nesta ordem:

1. Município suspeito, com falha ou ausente → **conferência manual** (sem indenização e sem alerta).
2. `acumulado < limite` → **indenização** = `valor_segurado × fator`.
3. `limite ≤ acumulado ≤ 1,2 × limite` e previsão 7 dias `< 5 mm` → **alerta**.
4. Fora dessas faixas → sem ação.

## Situação-problema: decisões e porquês

### 1. Não termina a tempo (consultas em sequência; meta de 400 municípios)
**Decisão:** uma task por município e por fonte, disparadas com `.map()` e executadas em
paralelo pelo `ThreadPoolTaskRunner` do Prefect (16 simultâneas). A carteira é agrupada antes,
então cada município é consultado uma única vez, mesmo com várias apólices. Um global
concurrency limit com slot decay controla o ritmo da OpenWeatherMap.
**Por quê:** o tempo total passa a depender do município mais lento, e não da soma de todos.
Para chegar a 400 municípios basta aumentar o paralelismo ou os workers, sem reescrever código.
O rate limit evita que o próprio paralelismo derrube a coleta com HTTP 429 no plano free.

### 2. Um erro para tudo
**Decisão:** cada município é isolado nas suas próprias tasks, com `retries=3` e backoff de
5, 20 e 60 s com jitter. Erros definitivos (401, 404, dado inválido) não são repetidos. Um
município que falha é registrado (log, artifact, `coleta.json`) e a coleta continua. As
apólices dele vão para conferência manual. Se mais de 20% dos municípios falharem, a coleta
termina com falha e a indenização não é disparada.
**Por quê:** uma falha pontual não pode impedir os outros produtores de receberem a lista do
dia. Já uma falha em massa indica problema sistêmico (API fora do ar, chave inválida), e
calcular indenizações sobre uma coleta majoritariamente quebrada seria pior do que não calcular.

### 3. Dados perdidos (notebook desligado)
**Decisão:** o agendamento fica no Prefect server, em `cron 0 6 * * *` com timezone
America/Sao_Paulo, e a execução fica nos workers em containers. O estado vive no Postgres e
os dados no volume compartilhado. Os workers são intercambiáveis (2 réplicas). Runs que não puderam ser
executadas ficam como `Late` e rodam quando um worker volta.
**Por quê:** nenhuma máquina individual é ponto único de falha. Se um worker cair, o outro
assume, e a falta de coleta fica visível na UI em vez de passar despercebida.

### 4. Pagamento indevido (estação com defeito registrou 0 mm)
**Decisão:** duas fontes independentes. Se a temperatura atual divergir mais de 3 °C entre
Open-Meteo e OpenWeatherMap, o município é marcado como suspeito e as apólices dele vão para
conferência manual. Município com falha em qualquer fonte, ou com série de chuva incompleta
ou com dias nulos, também vai para conferência manual. A indenização só é calculada a partir
da coleta oficial, que é gravada apenas quando a coleta termina com sucesso.
**Por quê:** a divergência entre as fontes é o sinal objetivo de dado não confiável. Na
dúvida, o sistema não paga automaticamente: encaminha para um humano.

### 5. Sem prova (contestação sem os dados usados no dia)
**Decisão:** o resultado de cada dia é gravado no armazenamento compartilhado, particionado
pela data (`dt=AAAA-MM-DD`). A coleta guarda, por município, a resposta
integral das duas APIs, a série diária, as temperaturas, o status e o motivo. Guarda também
a carteira exata usada (cópia e hash SHA-256) e os limiares aplicados. A indenização guarda a
decisão de cada apólice com o motivo, a versão da regra e o `flow_run_id` da coleta usada.
Toda execução, inclusive as que falham, fica em `execucoes/<flow_run_id>/`.
**Por quê:** diante de uma contestação, dá pra mostrar o dado bruto recebido de cada fonte, a
regra aplicada e o resultado, ligados por IDs de run do Prefect. Como cada execução tem a
sua pasta, um reprocessamento não apaga o histórico.

### 6. Chave exposta (escrita no código, circulando por e-mail)
**Decisão:** a API key fica num Secret Block (`owm-api-key`), criado pelo script de deploy
via `getpass`, sem eco e sem arquivo. Ela é carregada dentro da task, no worker, e nunca vira
parâmetro de task ou de flow. `raise_for_status()` não é usado, porque a mensagem dele traz a
URL com a `appid`: o status é verificado manualmente e o erro sanitizado é levantado fora do
`except`, sem encadear a exceção original. O logger do urllib3 fica em WARNING, e `.env` está
no `.gitignore`.
**Por quê:** a chave não aparece no código, no repositório, nos parâmetros nem nos logs, e um
teste automatizado verifica isso. A chave antiga, que circulou por e-mail, deve ser
considerada comprometida e revogada no painel da OpenWeatherMap.

## Requisitos obrigatórios → implementação

| Requisito | Implementação |
|---|---|
| Carteira `carteira.csv` | lida de `carteira.csv` (na imagem), validada em `calango_agro/carteira.py` |
| Open-Meteo | `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m` |
| OpenWeatherMap | `/data/2.5/weather` com `units=metric` |
| `@flow` e `@task` | `flows/coleta.py`, `flows/indenizacao.py` |
| Paralelização pelo Prefect | `.map()` + `ThreadPoolTaskRunner`, sem threads escritas à mão |
| Cada município uma única vez | `municipios_unicos()` antes do `.map()` |
| Retries nas tasks de captura | `retries=3`, backoff com jitter, `retry_condition_fn` |
| Pipelines desacoplados, dados pequenos | evento + Automation; payload só com `data_referencia` |
| Resultado diário por data, acessível a qualquer worker | bloco `LocalFileSystem` em volume montado em todos os workers, prefixo `dt=AAAA-MM-DD` |
| Variables ≤ 5.000 caracteres | nenhuma Variable carrega dados |
| API key em Secret Block, sem vazamento | `owm-api-key`; erros sem URL; testado |
| Coleta às 06:00 America/Sao_Paulo | `schedules` no `prefect.yaml` |
| Indenização sem agendamento | só `triggers` |
| Prefect 3.7.6 em Docker, Postgres, work pool | `docker-compose.yml` |
| Código dos flows na imagem | `Dockerfile` (`COPY`) + `set_working_directory` no `prefect.yaml` |

## Resultado gravado (auditoria)

Volume `calango-dados`, montado em `/data/calango` nos workers e navegável em http://localhost:8080:

```
coleta/dt=2026-12-14/coleta.json              versão oficial do dia (só coleta bem-sucedida)
coleta/dt=2026-12-14/carteira.csv             carteira exata usada
coleta/dt=2026-12-14/execucoes/<run_id>/      cada execução, inclusive as que falharam
indenizacao/dt=2026-12-14/decisoes.json       decisão por apólice + parâmetros + versão da regra
indenizacao/dt=2026-12-14/decisoes.csv        lista para o financeiro (separador ;, UTF-8)
indenizacao/dt=2026-12-14/execucoes/<run_id>/
```

## Decisões complementares

- **A coleta é sempre de "hoje":** as APIs devolvem temperatura atual e janelas relativas ao
  dia corrente, então uma `data_referencia` diferente de hoje é recusada.
- **Gatilho por evento próprio:** o evento é o último passo da coleta e só é emitido depois
  do teste dos 20% e da gravação oficial. A data de referência é calculada em tempo de
  execução e não existe nos parâmetros da run, então o evento é o que permite levar a data
  até a indenização.
- **Armazenamento em volume compartilhado + bloco do Prefect:** os flows gravam e leem pelo
  nome do bloco (`CALANGO_STORAGE_BLOCK`). No lab é um `LocalFileSystem` num volume Docker
  montado em todos os workers. Em produção com vários hosts, basta trocar o bloco por um
  `S3Bucket`, `GCSBucket` ou `AzureBlobStorage`, sem alterar o código.
- **Valores monetários em `Decimal`,** arredondados em 2 casas (meio para cima).

## Evidências

`evidencias.pdf` reúne os prints da execução: serviços e workers online, Secret Block
mascarado, agendamento com timezone, coleta paralela com suspeitos e falhas no log,
Automation e indenização disparada por ela, coleta com falha sem indenização e o resultado
gravado no volume de auditoria.
