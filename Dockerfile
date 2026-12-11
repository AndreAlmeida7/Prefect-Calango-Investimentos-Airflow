# Imagem dos workers: o código dos flows vai dentro da imagem.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/prefect/calango

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY calango_agro ./calango_agro
COPY flows ./flows
COPY scripts ./scripts
COPY carteira.csv .
COPY prefect.yaml .

ENV PYTHONPATH=/opt/prefect/calango \
    PYTHONUNBUFFERED=1
