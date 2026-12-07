# Databricks notebook source
# ============================================================
# BRONZE: Ingestão de Dados Climáticos (Parametrizado)
# ============================================================

# COMMAND ----------
# MAGIC %md
# MAGIC ## Configuração do Widget

# COMMAND ----------
# Criar widget para seleção da cidade
dbutils.widgets.dropdown(
    "cidade",
    "São Paulo",
    [
        "São Paulo", "Rio de Janeiro", "Belo Horizonte", "Brasília",
        "Salvador", "Fortaleza", "Manaus", "Curitiba", "Recife",
        "Porto Alegre", "Belém", "Goiânia", "Guarulhos", "Campinas",
        "São Luís", "Maceió", "Natal", "Campo Grande", "João Pessoa",
        "Teresina", "São Bernardo do Campo", "Nova Iguaçu", "Cuiabá",
        "Florianópolis", "Aracaju", "Vitória", "Macapá"
    ],
    "Cidade"
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Importar Bibliotecas e Definir Parâmetros

# COMMAND ----------
from pyspark.sql.functions import col, explode, arrays_zip, to_date, current_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType, DateType, ArrayType
import json

# Obter parâmetro do widget
cidade_selecionada = dbutils.widgets.get("cidade")
cidade_normalizada = cidade_selecionada.replace(" ", "_").lower()

print(f"Processando cidade: {cidade_selecionada}")
print(f"Nome normalizado: {cidade_normalizada}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Localizar Arquivo JSON Mais Recente

# COMMAND ----------
# Caminho da pasta da cidade no volume
pasta_cidade = f"/Volumes/clima/bronze/landing/{cidade_normalizada}"

# Listar arquivos da pasta
try:
    arquivos = dbutils.fs.ls(pasta_cidade)
    # Ordenar por nome (que contém timestamp) e pegar o mais recente
    arquivo_mais_recente = sorted(arquivos, key=lambda x: x.name, reverse=True)[0]
    caminho_json = arquivo_mais_recente.path
    print(f"Arquivo mais recente: {arquivo_mais_recente.name}")
    print(f"Caminho completo: {caminho_json}")
except Exception as e:
    raise Exception(f"Erro ao localizar arquivos para {cidade_selecionada}: {str(e)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Ler e Processar JSON

# COMMAND ----------
# Ler o arquivo JSON
df_raw = spark.read.option("multiline", "true").json(caminho_json)

# Exibir schema do JSON
print("Schema do JSON:")
df_raw.printSchema()

# Mostrar metadados
print("\nMetadados:")
df_raw.select("cidade", "data_extracao", "dias_esperados", "dias_recebidos").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Explodir Arrays em Linhas

# COMMAND ----------
# Extrair arrays do campo dados_climaticos.daily
df_exploded = df_raw.select(
    col("cidade"),
    col("latitude"),
    col("longitude"),
    col("data_extracao"),
    col("periodo_inicio"),
    col("periodo_fim"),
    col("dias_esperados"),
    col("dias_recebidos"),
    # Explodir os arrays diários em linhas
    explode(
        arrays_zip(
            col("dados_climaticos.daily.time").alias("data"),
            col("dados_climaticos.daily.temperature_2m_max").alias("temperatura_max"),
            col("dados_climaticos.daily.precipitation_sum").alias("precipitacao"),
            col("dados_climaticos.daily.weather_code").alias("codigo_tempo")
        )
    ).alias("daily")
).select(
    col("cidade"),
    col("latitude"),
    col("longitude"),
    to_date(col("daily.data")).alias("data"),
    col("daily.temperatura_max").cast("double").alias("temperatura_max"),
    col("daily.precipitacao").cast("double").alias("precipitacao"),
    col("daily.codigo_tempo").cast("int").alias("codigo_tempo"),
    to_date(col("data_extracao")).alias("data_extracao_arquivo"),
    current_timestamp().alias("data_carga_bronze")
)

print(f"Total de linhas processadas: {df_exploded.count()}")
df_exploded.show(5)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Criar ou Atualizar Tabela Bronze

# COMMAND ----------
# Nome da tabela bronze (uma por cidade)
tabela_bronze = f"clima.bronze.clima_{cidade_normalizada}"

# Criar tabela se não existir
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tabela_bronze} (
    cidade STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    data DATE,
    temperatura_max DOUBLE,
    precipitacao DOUBLE,
    codigo_tempo INT,
    data_extracao_arquivo DATE,
    data_carga_bronze TIMESTAMP
)
USING DELTA
COMMENT 'Tabela bronze com dados climáticos diários de {cidade_selecionada}'
""")

print(f"Tabela {tabela_bronze} pronta")

# COMMAND ----------
# MAGIC %md
# MAGIC ## MERGE para Evitar Duplicação

# COMMAND ----------
# Criar view temporária com os novos dados
df_exploded.createOrReplaceTempView("novos_dados")

# Executar MERGE usando cidade e data como chave
merge_query = f"""
MERGE INTO {tabela_bronze} AS target
USING novos_dados AS source
ON target.cidade = source.cidade 
   AND target.data = source.data
WHEN MATCHED THEN
  UPDATE SET
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.temperatura_max = source.temperatura_max,
    target.precipitacao = source.precipitacao,
    target.codigo_tempo = source.codigo_tempo,
    target.data_extracao_arquivo = source.data_extracao_arquivo,
    target.data_carga_bronze = source.data_carga_bronze
WHEN NOT MATCHED THEN
  INSERT (
    cidade, latitude, longitude, data, 
    temperatura_max, precipitacao, codigo_tempo,
    data_extracao_arquivo, data_carga_bronze
  )
  VALUES (
    source.cidade, source.latitude, source.longitude, source.data,
    source.temperatura_max, source.precipitacao, source.codigo_tempo,
    source.data_extracao_arquivo, source.data_carga_bronze
  )
"""

spark.sql(merge_query)
print("MERGE executado com sucesso")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Verificar Resultado

# COMMAND ----------
# Contar registros na tabela
contagem = spark.sql(f"SELECT COUNT(*) as total FROM {tabela_bronze}").collect()[0]['total']
print(f"\nTotal de registros na tabela {tabela_bronze}: {contagem}")

# Mostrar amostra dos dados
print("\nAmostra dos dados:")
spark.sql(f"""
SELECT 
    cidade,
    data,
    temperatura_max,
    precipitacao,
    codigo_tempo,
    data_extracao_arquivo
FROM {tabela_bronze}
ORDER BY data DESC
LIMIT 10
""").show()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Estatísticas da Carga

# COMMAND ----------
# Obter estatísticas da operação MERGE
print(f"""
{'='*60}
RESUMO DA CARGA BRONZE
{'='*60}
Cidade: {cidade_selecionada}
Tabela: {tabela_bronze}
Arquivo processado: {arquivo_mais_recente.name}
Linhas no arquivo: {df_exploded.count()}
Total na tabela: {contagem}
{'='*60}
""")

# Verificar período coberto
periodo = spark.sql(f"""
SELECT 
    MIN(data) as data_min,
    MAX(data) as data_max,
    COUNT(DISTINCT data) as dias_distintos
FROM {tabela_bronze}
""").collect()[0]

print(f"Período na tabela: {periodo['data_min']} a {periodo['data_max']}")
print(f"Dias distintos: {periodo['dias_distintos']}")