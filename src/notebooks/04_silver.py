# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — qualidade e consolidação
# MAGIC
# MAGIC A Silver mantém uma linha por cidade e dia. Registros que violam as regras abaixo não entram na tabela.

# COMMAND ----------

# O Job compartilha estes parâmetros com todas as tarefas de notebook.
dbutils.widgets.text("cidade", "TODAS", "Cidade")
dbutils.widgets.text("cidade_execucao", "TODAS", "Cidade do Job")
dbutils.widgets.text("data_inicio", "2023-01-01", "Data inicial")
dbutils.widgets.text("data_fim", "2025-12-31", "Data final")

import unicodedata

from pyspark.sql.functions import (
    col,
    concat_ws,
    count,
    current_date,
    current_timestamp,
    dayofmonth,
    lit,
    month,
    when,
    year,
    sum as spark_sum,
)
from pyspark.sql.window import Window

# COMMAND ----------

CIDADES = [
    "São Paulo", "Rio de Janeiro", "Belo Horizonte", "Brasília",
    "Salvador", "Fortaleza", "Manaus", "Curitiba", "Recife",
    "Porto Alegre", "Belém", "Goiânia", "Porto Velho", "Rio Branco",
    "Boa Vista", "Palmas", "São Luís", "Maceió", "Natal",
    "Campo Grande", "João Pessoa", "Teresina", "Cuiabá",
    "Florianópolis", "Aracaju", "Vitória", "Macapá",
]


def normalizar_nome(nome):
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode("ascii")
    return sem_acento.lower().replace(" ", "_")


tabelas_existentes = {
    linha["table_name"]
    for linha in spark.sql("""
        SELECT table_name
        FROM clima.information_schema.tables
        WHERE table_schema = 'bronze'
    """).collect()
}

nomes = [
    f"clima.bronze.clima_{normalizar_nome(cidade)}"
    for cidade in CIDADES
    if f"clima_{normalizar_nome(cidade)}" in tabelas_existentes
]

if not nomes:
    raise RuntimeError("Não encontrei tabelas Bronze das 27 capitais. Execute a extração e a carga primeiro.")
bronze = spark.table(nomes[0])

for nome in nomes[1:]:
    bronze = bronze.unionByName(spark.table(nome))

total_bronze = bronze.count()
if total_bronze == 0:
    raise RuntimeError("A Bronze está vazia.")

# COMMAND ----------

janela_chave = Window.partitionBy("cidade", "data")

com_regras = (
    bronze
    .withColumn("_chave_nula", col("cidade").isNull() | col("data").isNull())
    .withColumn("_chave_duplicada", count(lit(1)).over(janela_chave) > 1)
    .withColumn(
        "_medidas_nulas",
        col("temperatura_max").isNull() | col("precipitacao").isNull(),
    )
    .withColumn("_precipitacao_negativa", col("precipitacao") < 0)
    .withColumn("_data_futura", col("data") > current_date())
)

regras = [
    ("Chave cidade/data nula", "_chave_nula"),
    ("Chave cidade/data duplicada", "_chave_duplicada"),
    ("Temperatura ou precipitação nula", "_medidas_nulas"),
    ("Precipitação negativa", "_precipitacao_negativa"),
    ("Data posterior ao dia da execução", "_data_futura"),
]

for nome_regra, coluna_regra in regras:
    violacoes = com_regras.filter(col(coluna_regra)).count()
    print(f"{nome_regra}: {violacoes} linhas")

colunas_regras = [coluna for _, coluna in regras]
com_regras = com_regras.withColumn(
    "_motivos",
    concat_ws(
        "; ",
        *[when(col(coluna), lit(nome)) for nome, coluna in regras],
    ),
)

rejeitados = com_regras.filter(col("_motivos") != "")
validos = com_regras.filter(col("_motivos") == "").drop(*colunas_regras, "_motivos")

total_rejeitados = rejeitados.count()
total_validos = validos.count()

print(f"Total na Bronze: {total_bronze}")
print(f"Linhas rejeitadas: {total_rejeitados}")
print(f"Linhas que seguem para a Silver: {total_validos}")

if total_validos == 0:
    raise RuntimeError("Nenhuma linha passou pelas regras de qualidade.")

display(rejeitados.select("cidade", "data", "_motivos").limit(20))

# COMMAND ----------

silver_origem = validos.select(
    col("cidade").cast("string").alias("cidade"),
    col("latitude").cast("double").alias("latitude"),
    col("longitude").cast("double").alias("longitude"),
    col("data").cast("date").alias("data"),
    year("data").cast("int").alias("ano"),
    month("data").cast("int").alias("mes"),
    dayofmonth("data").cast("int").alias("dia"),
    col("temperatura_max").cast("double").alias("temperatura_max"),
    col("precipitacao").cast("double").alias("precipitacao"),
    col("codigo_tempo").cast("int").alias("codigo_tempo"),
    col("data_extracao_arquivo").cast("date").alias("data_extracao_arquivo"),
    current_timestamp().alias("data_carga_silver"),
)

spark.sql("""
    CREATE TABLE IF NOT EXISTS clima.silver.clima_diario (
        cidade STRING COMMENT 'Capital brasileira da observação',
        latitude DOUBLE COMMENT 'Latitude em graus decimais',
        longitude DOUBLE COMMENT 'Longitude em graus decimais',
        data DATE COMMENT 'Dia da observação',
        ano INT COMMENT 'Ano da observação',
        mes INT COMMENT 'Mês da observação',
        dia INT COMMENT 'Dia do mês',
        temperatura_max DOUBLE COMMENT 'Temperatura máxima diária em graus Celsius',
        precipitacao DOUBLE COMMENT 'Precipitação acumulada no dia em milímetros',
        codigo_tempo INT COMMENT 'Código meteorológico WMO',
        data_extracao_arquivo DATE COMMENT 'Data de extração usada como versão do registro',
        data_carga_silver TIMESTAMP COMMENT 'Momento da carga na Silver'
    )
    USING DELTA
    COMMENT 'Dados climáticos diários validados. Grão: uma linha por cidade e dia.'
""")

# COMMAND ----------

silver_origem.createOrReplaceTempView("origem_silver")

merge_sql = """
MERGE INTO clima.silver.clima_diario AS destino
USING origem_silver AS origem
ON destino.cidade = origem.cidade
   AND destino.data = origem.data
WHEN MATCHED AND origem.data_extracao_arquivo > destino.data_extracao_arquivo
  THEN UPDATE SET
    destino.latitude = origem.latitude,
    destino.longitude = origem.longitude,
    destino.ano = origem.ano,
    destino.mes = origem.mes,
    destino.dia = origem.dia,
    destino.temperatura_max = origem.temperatura_max,
    destino.precipitacao = origem.precipitacao,
    destino.codigo_tempo = origem.codigo_tempo,
    destino.data_extracao_arquivo = origem.data_extracao_arquivo,
    destino.data_carga_silver = origem.data_carga_silver
WHEN NOT MATCHED THEN INSERT (
    cidade, latitude, longitude, data, ano, mes, dia,
    temperatura_max, precipitacao, codigo_tempo,
    data_extracao_arquivo, data_carga_silver
) VALUES (
    origem.cidade, origem.latitude, origem.longitude, origem.data,
    origem.ano, origem.mes, origem.dia,
    origem.temperatura_max, origem.precipitacao, origem.codigo_tempo,
    origem.data_extracao_arquivo, origem.data_carga_silver
)
"""


def executar_merge():
    spark.sql(merge_sql)
    historico = spark.sql(
        "DESCRIBE HISTORY clima.silver.clima_diario LIMIT 1"
    ).first()
    metricas = historico["operationMetrics"] or {}

    inseridas = int(metricas.get("numTargetRowsInserted", "0"))
    atualizadas = int(metricas.get("numTargetRowsUpdated", "0"))
    removidas = int(metricas.get("numTargetRowsDeleted", "0"))

    return {
        "inseridas": inseridas,
        "atualizadas": atualizadas,
        "removidas": removidas,
        "alteradas": inseridas + atualizadas + removidas,
    }


primeiro_merge = executar_merge()
segundo_merge = executar_merge()

print(f"Primeiro MERGE: {primeiro_merge}")
print(f"Segundo MERGE: {segundo_merge}")

if segundo_merge["alteradas"] != 0:
    raise RuntimeError(
        "O segundo MERGE alterou linhas. Verifique a chave e a condição de versão."
    )

# COMMAND ----------

origem_resumo = silver_origem.agg(
    count("*").alias("linhas"),
    spark_sum("temperatura_max").alias("soma_temperatura"),
    spark_sum("precipitacao").alias("soma_precipitacao"),
).first()

silver_resumo = spark.table("clima.silver.clima_diario").agg(
    count("*").alias("linhas"),
    spark_sum("temperatura_max").alias("soma_temperatura"),
    spark_sum("precipitacao").alias("soma_precipitacao"),
).first()

conferencia_ok = (
    origem_resumo["linhas"] == silver_resumo["linhas"]
    and abs(origem_resumo["soma_temperatura"] - silver_resumo["soma_temperatura"]) < 0.01
    and abs(origem_resumo["soma_precipitacao"] - silver_resumo["soma_precipitacao"]) < 0.01
)

print(f"Bronze válida: {origem_resumo}")
print(f"Silver: {silver_resumo}")
print(f"Conferência Bronze x Silver: {'OK' if conferencia_ok else 'DIVERGÊNCIA'}")

if not conferencia_ok:
    raise RuntimeError("A contagem ou as somas da Silver não conferem com a Bronze válida.")

display(
    spark.table("clima.silver.clima_diario")
    .orderBy(col("data").desc(), col("cidade"))
    .limit(10)
)
