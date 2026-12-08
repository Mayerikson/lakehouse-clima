# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — leitura da landing
# MAGIC
# MAGIC O mesmo notebook atende uma cidade ou todas. O nome da pasta e da tabela é calculado a partir do parâmetro.

# COMMAND ----------

import unicodedata

from pyspark.sql.functions import (
    arrays_zip,
    col,
    current_timestamp,
    explode,
    lit,
    to_date,
    to_timestamp,
)

# COMMAND ----------

CIDADES = [
    "São Paulo", "Rio de Janeiro", "Belo Horizonte", "Brasília",
    "Salvador", "Fortaleza", "Manaus", "Curitiba", "Recife",
    "Porto Alegre", "Belém", "Goiânia", "Porto Velho", "Rio Branco",
    "Boa Vista", "Palmas", "São Luís", "Maceió", "Natal",
    "Campo Grande", "João Pessoa", "Teresina", "Cuiabá",
    "Florianópolis", "Aracaju", "Vitória", "Macapá",
]

dbutils.widgets.dropdown("cidade", "TODAS", ["TODAS"] + CIDADES, "Cidade")
dbutils.widgets.text("cidade_execucao", "TODAS", "Cidade do Job")
dbutils.widgets.text("data_inicio", "2023-01-01", "Data inicial")
dbutils.widgets.text("data_fim", "2025-12-31", "Data final")

cidade_param = dbutils.widgets.get("cidade").strip()
data_inicio = dbutils.widgets.get("data_inicio").strip()
data_fim = dbutils.widgets.get("data_fim").strip()

# COMMAND ----------

def normalizar_nome(nome):
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode("ascii")
    return sem_acento.lower().replace(" ", "_")


def carregar_cidade(cidade):
    nome_tabela = normalizar_nome(cidade)
    tabela = f"clima.bronze.clima_{nome_tabela}"
    pasta = f"/Volumes/clima/bronze/landing/{nome_tabela}"

    arquivos = [arquivo for arquivo in dbutils.fs.ls(pasta) if arquivo.name.endswith(".json")]
    if not arquivos:
        raise FileNotFoundError(f"Nenhum JSON encontrado na landing de {cidade}: {pasta}")

    arquivo_recente = sorted(arquivos, key=lambda item: item.name)[-1]
    bruto = spark.read.option("multiLine", "true").json(arquivo_recente.path)

    metadados = bruto.select(
        "cidade", "latitude", "longitude", "data_extracao", "dias_recebidos"
    ).first()

    if metadados["cidade"] != cidade:
        raise ValueError(f"O arquivo {arquivo_recente.path} pertence a outra cidade.")

    dados = bruto.select(
        col("cidade"),
        col("latitude"),
        col("longitude"),
        col("data_extracao"),
        explode(
            arrays_zip(
                col("dados_climaticos.daily.time").alias("data"),
                col("dados_climaticos.daily.temperature_2m_max").alias("temperatura_max"),
                col("dados_climaticos.daily.precipitation_sum").alias("precipitacao"),
                col("dados_climaticos.daily.weather_code").alias("codigo_tempo"),
            )
        ).alias("dia"),
    ).select(
        col("cidade"),
        col("latitude").cast("double").alias("latitude"),
        col("longitude").cast("double").alias("longitude"),
        to_date(col("dia.data")).alias("data"),
        col("dia.temperatura_max").cast("double").alias("temperatura_max"),
        col("dia.precipitacao").cast("double").alias("precipitacao"),
        col("dia.codigo_tempo").cast("int").alias("codigo_tempo"),
        to_date(to_timestamp(col("data_extracao"))).alias("data_extracao_arquivo"),
        current_timestamp().alias("data_carga_bronze"),
    ).filter(
        (col("data") >= lit(data_inicio).cast("date"))
        & (col("data") <= lit(data_fim).cast("date"))
    )

    total_arquivo = int(metadados["dias_recebidos"])
    total_origem = dados.count()
    if total_origem != total_arquivo:
        raise ValueError(
            f"{cidade}: o JSON informa {total_arquivo} dias, mas a Bronze preparou {total_origem} linhas."
        )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabela} (
            cidade STRING COMMENT 'Capital brasileira consultada',
            latitude DOUBLE COMMENT 'Latitude em graus decimais',
            longitude DOUBLE COMMENT 'Longitude em graus decimais',
            data DATE COMMENT 'Data da observação diária',
            temperatura_max DOUBLE COMMENT 'Temperatura máxima diária em graus Celsius',
            precipitacao DOUBLE COMMENT 'Precipitação acumulada no dia em milímetros',
            codigo_tempo INT COMMENT 'Código meteorológico WMO',
            data_extracao_arquivo DATE COMMENT 'Data em que o arquivo foi extraído da API',
            data_carga_bronze TIMESTAMP COMMENT 'Momento da gravação na Bronze'
        )
        USING DELTA
        COMMENT 'Dados diários da Open-Meteo para {cidade}. Grão: cidade e dia.'
    """)

    dados.createOrReplaceTempView("origem_bronze")

    spark.sql(f"""
        MERGE INTO {tabela} AS destino
        USING origem_bronze AS origem
        ON destino.cidade = origem.cidade
           AND destino.data = origem.data
        WHEN MATCHED AND origem.data_extracao_arquivo > destino.data_extracao_arquivo
          THEN UPDATE SET
            destino.latitude = origem.latitude,
            destino.longitude = origem.longitude,
            destino.temperatura_max = origem.temperatura_max,
            destino.precipitacao = origem.precipitacao,
            destino.codigo_tempo = origem.codigo_tempo,
            destino.data_extracao_arquivo = origem.data_extracao_arquivo,
            destino.data_carga_bronze = origem.data_carga_bronze
        WHEN NOT MATCHED THEN INSERT (
            cidade, latitude, longitude, data, temperatura_max, precipitacao,
            codigo_tempo, data_extracao_arquivo, data_carga_bronze
        ) VALUES (
            origem.cidade, origem.latitude, origem.longitude, origem.data,
            origem.temperatura_max, origem.precipitacao, origem.codigo_tempo,
            origem.data_extracao_arquivo, origem.data_carga_bronze
        )
    """)

    origem_resumo = dados.agg(
        {"temperatura_max": "sum", "precipitacao": "sum"}
    ).first()

    bronze_periodo = spark.table(tabela).filter(
        (col("cidade") == cidade)
        & (col("data") >= lit(data_inicio).cast("date"))
        & (col("data") <= lit(data_fim).cast("date"))
    )

    bronze_resumo = bronze_periodo.agg(
        {"temperatura_max": "sum", "precipitacao": "sum"}
    ).first()
    total_bronze = bronze_periodo.count()

    soma_temp_origem = origem_resumo["sum(temperatura_max)"] or 0.0
    soma_precip_origem = origem_resumo["sum(precipitacao)"] or 0.0
    soma_temp_bronze = bronze_resumo["sum(temperatura_max)"] or 0.0
    soma_precip_bronze = bronze_resumo["sum(precipitacao)"] or 0.0

    if (
        total_bronze != total_origem
        or abs(soma_temp_bronze - soma_temp_origem) >= 0.01
        or abs(soma_precip_bronze - soma_precip_origem) >= 0.01
    ):
        raise RuntimeError(f"A conferência da Bronze não bateu para {cidade}.")

    print(
        f"{cidade}: {total_bronze} linhas conferidas em {tabela}. "
        f"Arquivo usado: {arquivo_recente.name}"
    )


if cidade_param.upper() == "TODAS":
    cidades_selecionadas = CIDADES
else:
    if cidade_param not in CIDADES:
        raise ValueError(f"Cidade não reconhecida: {cidade_param}")
    cidades_selecionadas = [cidade_param]

for cidade_atual in cidades_selecionadas:
    carregar_cidade(cidade_atual)
