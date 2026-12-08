# Databricks notebook source
# MAGIC %md
# MAGIC # Análise exploratória da Bronze
# MAGIC
# MAGIC Rode este notebook depois da carga Bronze. A ideia é observar o conteúdo antes de avaliar as regras da Silver.

# COMMAND ----------

import unicodedata

from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    current_date,
    isnan,
    max as spark_max,
    min as spark_min,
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
dados = spark.table(nomes[0])

for nome in nomes[1:]:
    dados = dados.unionByName(spark.table(nome))

total = dados.count()
print(f"Tabelas encontradas: {len(nomes)}")
print(f"Linhas na Bronze: {total}")

# COMMAND ----------

# isnan é aplicado somente às colunas numéricas.
colunas_numericas = ["latitude", "longitude", "temperatura_max", "precipitacao"]
colunas_demais = ["cidade", "data", "codigo_tempo", "data_extracao_arquivo"]

for coluna in colunas_numericas:
    quantidade = dados.filter(col(coluna).isNull() | isnan(col(coluna))).count()
    print(f"{coluna}: {quantidade} valores nulos ou NaN")

for coluna in colunas_demais:
    quantidade = dados.filter(col(coluna).isNull()).count()
    print(f"{coluna}: {quantidade} valores nulos")

# COMMAND ----------

duplicados = (
    dados.groupBy("cidade", "data")
    .agg(count("*").alias("quantidade"))
    .filter(col("quantidade") > 1)
)

print(f"Chaves cidade/data duplicadas: {duplicados.count()}")
display(duplicados.orderBy(col("quantidade").desc()).limit(20))

# COMMAND ----------

perfil = dados.agg(
    spark_min("data").alias("primeiro_dia"),
    spark_max("data").alias("ultimo_dia"),
    spark_min("temperatura_max").alias("temperatura_minima"),
    spark_max("temperatura_max").alias("temperatura_maxima"),
    spark_min("precipitacao").alias("precipitacao_minima"),
    spark_max("precipitacao").alias("precipitacao_maxima"),
    countDistinct("cidade").alias("cidades"),
    countDistinct("data").alias("dias_distintos"),
)

display(perfil)

# COMMAND ----------

cobertura = dados.groupBy("cidade").agg(
    spark_min("data").alias("data_inicio"),
    spark_max("data").alias("data_fim"),
    countDistinct("data").alias("dias"),
).orderBy("cidade")

display(cobertura)

# COMMAND ----------

precipitacao_negativa = dados.filter(col("precipitacao") < 0).count()
data_futura = dados.filter(col("data") > current_date()).count()

print(f"Registros com precipitação negativa: {precipitacao_negativa}")
print(f"Registros com data futura: {data_futura}")
