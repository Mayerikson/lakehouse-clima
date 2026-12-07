# Databricks notebook source
# ============================================================
# ANÁLISE EXPLORATÓRIA: Perfil de Qualidade da Bronze
# ============================================================

# COMMAND ----------
# MAGIC %md
# MAGIC ## Listar Todas as Tabelas Bronze

# COMMAND ----------
from pyspark.sql.functions import col, count, countDistinct, min, max, sum, when, isnan, isnull, datediff, lit

# Listar todas as tabelas bronze
tabelas_bronze = spark.sql("""
    SELECT table_name 
    FROM clima.information_schema.tables 
    WHERE table_schema = 'bronze' 
      AND table_name LIKE 'clima_%'
    ORDER BY table_name
""").collect()

print(f"Total de tabelas bronze encontradas: {len(tabelas_bronze)}")
for tabela in tabelas_bronze:
    print(f"  - {tabela['table_name']}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Consolidar Dados de Todas as Cidades

# COMMAND ----------
# Unir todas as tabelas bronze em um único DataFrame
dfs = []
for tabela in tabelas_bronze:
    nome_tabela = f"clima.bronze.{tabela['table_name']}"
    df = spark.table(nome_tabela)
    dfs.append(df)

# Union de todos os DataFrames
if len(dfs) > 0:
    df_bronze_completo = dfs[0]
    for df in dfs[1:]:
        df_bronze_completo = df_bronze_completo.union(df)
    
    print(f"Total de registros consolidados: {df_bronze_completo.count()}")
else:
    raise Exception("Nenhuma tabela bronze encontrada")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Análise de Nulos por Coluna

# COMMAND ----------
print("="*60)
print("ANÁLISE DE NULOS")
print("="*60)

# Contar nulos em cada coluna
total_registros = df_bronze_completo.count()

colunas_analisar = [
    "cidade", "latitude", "longitude", "data", 
    "temperatura_max", "precipitacao", "codigo_tempo"
]

for coluna in colunas_analisar:
    nulos = df_bronze_completo.filter(
        col(coluna).isNull() | isnan(col(coluna))
    ).count()
    percentual = (nulos / total_registros) * 100
    print(f"{coluna:20s}: {nulos:6d} nulos ({percentual:5.2f}%)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Análise de Duplicados

# COMMAND ----------
print("\n" + "="*60)
print("ANÁLISE DE DUPLICADOS")
print("="*60)

# Verificar duplicados na chave (cidade, data)
duplicados = df_bronze_completo.groupBy("cidade", "data").count().filter(col("count") > 1)
total_duplicados = duplicados.count()

print(f"Total de combinações (cidade, data) duplicadas: {total_duplicados}")

if total_duplicados > 0:
    print("\nExemplos de duplicados:")
    duplicados.orderBy(col("count").desc()).show(10)
else:
    print("Nenhuma duplicação encontrada na chave (cidade, data)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Estatísticas Descritivas (Min, Max, Média)

# COMMAND ----------
print("\n" + "="*60)
print("ESTATÍSTICAS DESCRITIVAS")
print("="*60)

# Temperatura
stats_temp = df_bronze_completo.select(
    min("temperatura_max").alias("temp_min"),
    max("temperatura_max").alias("temp_max"),
    count(when(col("temperatura_max").isNotNull(), 1)).alias("temp_count")
).collect()[0]

print(f"\nTemperatura Máxima:")
print(f"  Mínima: {stats_temp['temp_min']} °C")
print(f"  Máxima: {stats_temp['temp_max']} °C")
print(f"  Registros válidos: {stats_temp['temp_count']}")

# Precipitação
stats_precip = df_bronze_completo.select(
    min("precipitacao").alias("precip_min"),
    max("precipitacao").alias("precip_max"),
    count(when(col("precipitacao").isNotNull(), 1)).alias("precip_count")
).collect()[0]

print(f"\nPrecipitação:")
print(f"  Mínima: {stats_precip['precip_min']} mm")
print(f"  Máxima: {stats_precip['precip_max']} mm")
print(f"  Registros válidos: {stats_precip['precip_count']}")

# Código do tempo
stats_codigo = df_bronze_completo.select(
    min("codigo_tempo").alias("codigo_min"),
    max("codigo_tempo").alias("codigo_max"),
    countDistinct("codigo_tempo").alias("codigos_distintos")
).collect()[0]

print(f"\nCódigo do Tempo:")
print(f"  Mínimo: {stats_codigo['codigo_min']}")
print(f"  Máximo: {stats_codigo['codigo_max']}")
print(f"  Códigos distintos: {stats_codigo['codigos_distintos']}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Distribuição de Valores Extremos

# COMMAND ----------
print("\n" + "="*60)
print("VALORES EXTREMOS")
print("="*60)

# Temperaturas extremas (abaixo de -10 ou acima de 50)
temp_extremas = df_bronze_completo.filter(
    (col("temperatura_max") < -10) | (col("temperatura_max") > 50)
).count()
print(f"\nTemperaturas extremas (< -10°C ou > 50°C): {temp_extremas}")

if temp_extremas > 0:
    print("Exemplos:")
    df_bronze_completo.filter(
        (col("temperatura_max") < -10) | (col("temperatura_max") > 50)
    ).select("cidade", "data", "temperatura_max").show(10)

# Precipitação extrema (acima de 300mm em um dia)
precip_extrema = df_bronze_completo.filter(col("precipitacao") > 300).count()
print(f"\nPrecipitação extrema (> 300mm): {precip_extrema}")

if precip_extrema > 0:
    print("Exemplos:")
    df_bronze_completo.filter(
        col("precipitacao") > 300
    ).select("cidade", "data", "precipitacao").show(10)

# Valores negativos inválidos
precip_negativa = df_bronze_completo.filter(col("precipitacao") < 0).count()
print(f"\nPrecipitação negativa (inválida): {precip_negativa}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Análise de Cobertura Temporal

# COMMAND ----------
print("\n" + "="*60)
print("COBERTURA TEMPORAL")
print("="*60)

# Período coberto por cidade
cobertura = df_bronze_completo.groupBy("cidade").agg(
    min("data").alias("data_inicio"),
    max("data").alias("data_fim"),
    countDistinct("data").alias("dias_distintos")
).orderBy("cidade")

print("\nPeríodo coberto por cidade:")
cobertura.show(30, truncate=False)

# Verificar se todas as cidades têm o mesmo período
periodo_esperado = spark.sql("""
    SELECT 
        DATE('2023-01-01') as inicio_esperado,
        DATE('2025-12-31') as fim_esperado,
        DATEDIFF(DATE('2025-12-31'), DATE('2023-01-01')) + 1 as dias_esperados
""").collect()[0]

print(f"\nPeríodo esperado: {periodo_esperado['inicio_esperado']} a {periodo_esperado['fim_esperado']}")
print(f"Dias esperados: {periodo_esperado['dias_esperados']}")

# Cidades com cobertura incompleta
cidades_incompletas = cobertura.filter(
    col("dias_distintos") < periodo_esperado['dias_esperados']
)
total_incompletas = cidades_incompletas.count()

print(f"\nCidades com cobertura incompleta: {total_incompletas}")
if total_incompletas > 0:
    cidades_incompletas.show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Análise de Gaps (Datas Faltantes)

# COMMAND ----------
print("\n" + "="*60)
print("ANÁLISE DE GAPS (DATAS FALTANTES)")
print("="*60)

# Para cada cidade, verificar se há gaps na sequência de datas
from pyspark.sql.window import Window
from pyspark.sql.functions import lag, datediff

# Criar window particionado por cidade e ordenado por data
window_spec = Window.partitionBy("cidade").orderBy("data")

# Calcular diferença entre datas consecutivas
df_com_gaps = df_bronze_completo.select(
    "cidade", "data"
).distinct().withColumn(
    "data_anterior", lag("data").over(window_spec)
).withColumn(
    "dias_diferenca", datediff(col("data"), col("data_anterior"))
)

# Identificar gaps (diferença > 1 dia)
gaps = df_com_gaps.filter(col("dias_diferenca") > 1)
total_gaps = gaps.count()

print(f"Total de gaps encontrados: {total_gaps}")

if total_gaps > 0:
    print("\nExemplos de gaps (datas com mais de 1 dia de diferença):")
    gaps.select(
        "cidade", "data_anterior", "data", "dias_diferenca"
    ).orderBy(col("dias_diferenca").desc()).show(20, truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Resumo Geral

# COMMAND ----------
print("\n" + "="*60)
print("RESUMO GERAL DO PERFIL DE DADOS")
print("="*60)

total_cidades = df_bronze_completo.select("cidade").distinct().count()
total_registros = df_bronze_completo.count()

print(f"""
Total de cidades: {total_cidades}
Total de registros: {total_registros}
Período: {periodo_esperado['inicio_esperado']} a {periodo_esperado['fim_esperado']}

QUALIDADE DOS DADOS:
- Duplicados (cidade, data): {total_duplicados}
- Temperaturas extremas: {temp_extremas}
- Precipitação negativa: {precip_negativa}
- Precipitação extrema (>300mm): {precip_extrema}
- Cidades com cobertura incompleta: {total_incompletas}
- Gaps de datas: {total_gaps}
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Recomendações para Regras de Data Quality

# COMMAND ----------
print("\n" + "="*60)
print("RECOMENDAÇÕES PARA REGRAS DE DATA QUALITY (SILVER)")
print("="*60)

print("""
Com base na análise, sugerimos as seguintes regras:

REGRA 1: Validar temperatura dentro de faixa realista
  - Rejeitar: temperatura_max < -20°C ou > 50°C
  - Ação: Marcar como inválido ou descartar

REGRA 2: Validar precipitação não-negativa
  - Rejeitar: precipitacao < 0
  - Ação: Descartar registro

REGRA 3: Validar presença de valores obrigatórios
  - Rejeitar: cidade, data, temperatura_max ou precipitacao nulos
  - Ação: Descartar registro
""")