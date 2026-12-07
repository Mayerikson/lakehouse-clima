# Databricks notebook source
# ============================================================
# GOLD: Tabelas Agregadas para Análise
# ============================================================

# COMMAND ----------
# MAGIC %md
# MAGIC ## Verificar Dados da Silver

# COMMAND ----------
from pyspark.sql.functions import col, count, sum as spark_sum

# Verificar se a Silver tem dados
total_silver = spark.sql("SELECT COUNT(*) as total FROM clima.silver.clima_diario").collect()[0]['total']
print(f"Total de registros na Silver: {total_silver}")

if total_silver == 0:
    raise Exception("Tabela Silver está vazia. Execute o notebook Silver primeiro.")

# Amostra da Silver
print("\nAmostra da Silver:")
spark.sql("""
    SELECT cidade, data, ano, temperatura_max, precipitacao
    FROM clima.silver.clima_diario
    ORDER BY data DESC
    LIMIT 5
""").show()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold 1: Eventos Extremos por Cidade e Ano

# COMMAND ----------
print("="*60)
print("CRIANDO GOLD 1: eventos_extremos_por_cidade_ano")
print("="*60)

# Criar tabela Gold 1 com CREATE OR REPLACE
spark.sql("""
CREATE OR REPLACE TABLE clima.gold.eventos_extremos_por_cidade_ano (
    cidade STRING COMMENT 'Nome da capital brasileira',
    ano INT COMMENT 'Ano da observação',
    dias_calor_extremo INT COMMENT 'Quantidade de dias com temperatura máxima acima de 35°C',
    dias_chuva_forte INT COMMENT 'Quantidade de dias com precipitação acima de 50mm',
    total_dias_observados INT COMMENT 'Total de dias com dados válidos no ano',
    temperatura_max_ano DOUBLE COMMENT 'Temperatura máxima registrada no ano',
    precipitacao_total_ano DOUBLE COMMENT 'Precipitação total acumulada no ano em mm'
)
USING DELTA
COMMENT 'Tabela Gold com contagem de eventos climáticos extremos por cidade e ano. Grão: 1 linha por cidade e ano.'
AS
SELECT 
    cidade,
    ano,
    SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END) as dias_calor_extremo,
    SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END) as dias_chuva_forte,
    COUNT(*) as total_dias_observados,
    MAX(temperatura_max) as temperatura_max_ano,
    SUM(precipitacao) as precipitacao_total_ano
FROM clima.silver.clima_diario
GROUP BY cidade, ano
ORDER BY cidade, ano
""")

print("Tabela clima.gold.eventos_extremos_por_cidade_ano criada")

# Mostrar amostra
print("\nAmostra da Gold 1:")
spark.sql("""
    SELECT * 
    FROM clima.gold.eventos_extremos_por_cidade_ano
    ORDER BY dias_calor_extremo DESC, dias_chuva_forte DESC
    LIMIT 10
""").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold 2: Ranking de Cidades com Mais Eventos Extremos

# COMMAND ----------
print("\n" + "="*60)
print("CRIANDO GOLD 2: ranking_cidades_extremos")
print("="*60)

# Criar tabela Gold 2 com CREATE OR REPLACE
spark.sql("""
CREATE OR REPLACE TABLE clima.gold.ranking_cidades_extremos (
    cidade STRING COMMENT 'Nome da capital brasileira',
    total_dias_calor_extremo INT COMMENT 'Total de dias com temperatura máxima acima de 35°C no período 2023-2025',
    total_dias_chuva_forte INT COMMENT 'Total de dias com precipitação acima de 50mm no período 2023-2025',
    total_eventos_extremos INT COMMENT 'Soma de dias de calor extremo e chuva forte',
    temperatura_maxima_absoluta DOUBLE COMMENT 'Temperatura máxima absoluta registrada no período',
    precipitacao_maxima_diaria DOUBLE COMMENT 'Precipitação máxima em um único dia no período',
    precipitacao_total_periodo DOUBLE COMMENT 'Precipitação total acumulada no período em mm',
    ranking_calor INT COMMENT 'Posição no ranking de dias de calor extremo',
    ranking_chuva INT COMMENT 'Posição no ranking de dias de chuva forte'
)
USING DELTA
COMMENT 'Tabela Gold com ranking das cidades por eventos climáticos extremos no período 2023-2025. Grão: 1 linha por cidade.'
AS
WITH agregacao_cidade AS (
    SELECT 
        cidade,
        SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END) as total_dias_calor_extremo,
        SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END) as total_dias_chuva_forte,
        MAX(temperatura_max) as temperatura_maxima_absoluta,
        MAX(precipitacao) as precipitacao_maxima_diaria,
        SUM(precipitacao) as precipitacao_total_periodo
    FROM clima.silver.clima_diario
    GROUP BY cidade
)
SELECT 
    cidade,
    total_dias_calor_extremo,
    total_dias_chuva_forte,
    total_dias_calor_extremo + total_dias_chuva_forte as total_eventos_extremos,
    temperatura_maxima_absoluta,
    precipitacao_maxima_diaria,
    precipitacao_total_periodo,
    RANK() OVER (ORDER BY total_dias_calor_extremo DESC) as ranking_calor,
    RANK() OVER (ORDER BY total_dias_chuva_forte DESC) as ranking_chuva
FROM agregacao_cidade
ORDER BY total_eventos_extremos DESC
""")

print("Tabela clima.gold.ranking_cidades_extremos criada")

# Mostrar amostra
print("\nAmostra da Gold 2:")
spark.sql("""
    SELECT 
        cidade,
        total_dias_calor_extremo,
        total_dias_chuva_forte,
        total_eventos_extremos,
        ranking_calor,
        ranking_chuva
    FROM clima.gold.ranking_cidades_extremos
    ORDER BY total_eventos_extremos DESC
    LIMIT 10
""").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 1: Gold 1 vs Silver (Contagem de Registros)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 1: CONTAGEM DE REGISTROS")
print("="*60)

# Contar combinações únicas (cidade, ano) na Silver
count_silver_cidade_ano = spark.sql("""
    SELECT COUNT(DISTINCT cidade, ano) as total
    FROM clima.silver.clima_diario
""").collect()[0]['total']

# Contar registros na Gold 1
count_gold1 = spark.sql("""
    SELECT COUNT(*) as total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]['total']

print(f"Combinações (cidade, ano) na Silver: {count_silver_cidade_ano}")
print(f"Registros na Gold 1: {count_gold1}")
print(f"Diferença: {count_gold1 - count_silver_cidade_ano}")

if count_silver_cidade_ano == count_gold1:
    print("CONFERÊNCIA 1: OK - Contagem de (cidade, ano) bate")
else:
    print("CONFERÊNCIA 1: DIVERGÊNCIA - Verificar agregação")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 2: Gold 1 vs Silver (Soma de Dias de Calor Extremo)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 2: DIAS DE CALOR EXTREMO")
print("="*60)

# Contar dias de calor extremo na Silver
dias_calor_silver = spark.sql("""
    SELECT SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END) as total
    FROM clima.silver.clima_diario
""").collect()[0]['total']

# Somar dias de calor extremo na Gold 1
dias_calor_gold1 = spark.sql("""
    SELECT SUM(dias_calor_extremo) as total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]['total']

print(f"Dias de calor extremo na Silver: {dias_calor_silver}")
print(f"Soma de dias_calor_extremo na Gold 1: {dias_calor_gold1}")
print(f"Diferença: {dias_calor_gold1 - dias_calor_silver}")

if dias_calor_silver == dias_calor_gold1:
    print("CONFERÊNCIA 2: OK - Soma de dias de calor extremo bate")
else:
    print("CONFERÊNCIA 2: DIVERGÊNCIA - Verificar cálculo")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 3: Gold 1 vs Silver (Soma de Dias de Chuva Forte)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 3: DIAS DE CHUVA FORTE")
print("="*60)

# Contar dias de chuva forte na Silver
dias_chuva_silver = spark.sql("""
    SELECT SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END) as total
    FROM clima.silver.clima_diario
""").collect()[0]['total']

# Somar dias de chuva forte na Gold 1
dias_chuva_gold1 = spark.sql("""
    SELECT SUM(dias_chuva_forte) as total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]['total']

print(f"Dias de chuva forte na Silver: {dias_chuva_silver}")
print(f"Soma de dias_chuva_forte na Gold 1: {dias_chuva_gold1}")
print(f"Diferença: {dias_chuva_gold1 - dias_chuva_silver}")

if dias_chuva_silver == dias_chuva_gold1:
    print("CONFERÊNCIA 3: OK - Soma de dias de chuva forte bate")
else:
    print("CONFERÊNCIA 3: DIVERGÊNCIA - Verificar cálculo")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 4: Gold 1 vs Silver (Precipitação Total)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 4: PRECIPITAÇÃO TOTAL")
print("="*60)

# Somar precipitação na Silver
precip_silver = spark.sql("""
    SELECT SUM(precipitacao) as total
    FROM clima.silver.clima_diario
""").collect()[0]['total']

# Somar precipitação na Gold 1
precip_gold1 = spark.sql("""
    SELECT SUM(precipitacao_total_ano) as total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]['total']

print(f"Precipitação total na Silver: {precip_silver:.2f} mm")
print(f"Soma de precipitacao_total_ano na Gold 1: {precip_gold1:.2f} mm")
print(f"Diferença: {abs(precip_gold1 - precip_silver):.2f} mm")

if abs(precip_silver - precip_gold1) < 0.01:
    print("CONFERÊNCIA 4: OK - Precipitação total bate")
else:
    print("CONFERÊNCIA 4: DIVERGÊNCIA - Verificar agregação")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 5: Gold 2 vs Silver (Contagem de Cidades)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 5: CONTAGEM DE CIDADES")
print("="*60)

# Contar cidades distintas na Silver
cidades_silver = spark.sql("""
    SELECT COUNT(DISTINCT cidade) as total
    FROM clima.silver.clima_diario
""").collect()[0]['total']

# Contar registros na Gold 2
cidades_gold2 = spark.sql("""
    SELECT COUNT(*) as total
    FROM clima.gold.ranking_cidades_extremos
""").collect()[0]['total']

print(f"Cidades distintas na Silver: {cidades_silver}")
print(f"Registros na Gold 2: {cidades_gold2}")
print(f"Diferença: {cidades_gold2 - cidades_silver}")

if cidades_silver == cidades_gold2:
    print("CONFERÊNCIA 5: OK - Contagem de cidades bate")
else:
    print("CONFERÊNCIA 5: DIVERGÊNCIA - Verificar agregação")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência 6: Gold 2 vs Gold 1 (Totais de Eventos)

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA 6: TOTAIS DE EVENTOS (Gold 2 vs Gold 1)")
print("="*60)

# Somar eventos na Gold 1
eventos_gold1 = spark.sql("""
    SELECT 
        SUM(dias_calor_extremo) as total_calor,
        SUM(dias_chuva_forte) as total_chuva
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]

# Somar eventos na Gold 2
eventos_gold2 = spark.sql("""
    SELECT 
        SUM(total_dias_calor_extremo) as total_calor,
        SUM(total_dias_chuva_forte) as total_chuva
    FROM clima.gold.ranking_cidades_extremos
""").collect()[0]

print(f"Total dias calor extremo - Gold 1: {eventos_gold1['total_calor']}")
print(f"Total dias calor extremo - Gold 2: {eventos_gold2['total_calor']}")
print(f"Diferença: {eventos_gold2['total_calor'] - eventos_gold1['total_calor']}")

print(f"\nTotal dias chuva forte - Gold 1: {eventos_gold1['total_chuva']}")
print(f"Total dias chuva forte - Gold 2: {eventos_gold2['total_chuva']}")
print(f"Diferença: {eventos_gold2['total_chuva'] - eventos_gold1['total_chuva']}")

if (eventos_gold1['total_calor'] == eventos_gold2['total_calor'] and
    eventos_gold1['total_chuva'] == eventos_gold2['total_chuva']):
    print("\nCONFERÊNCIA 6: OK - Totais da Gold 2 batem com Gold 1")
else:
    print("\nCONFERÊNCIA 6: DIVERGÊNCIA - Verificar agregação")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Resumo Final das Tabelas Gold

# COMMAND ----------
print("\n" + "="*60)
print("RESUMO FINAL DAS TABELAS GOLD")
print("="*60)

# Estatísticas da Gold 1
stats_gold1 = spark.sql("""
    SELECT 
        COUNT(*) as total_registros,
        COUNT(DISTINCT cidade) as total_cidades,
        COUNT(DISTINCT ano) as total_anos,
        SUM(dias_calor_extremo) as total_dias_calor,
        SUM(dias_chuva_forte) as total_dias_chuva
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").collect()[0]

print(f"""
GOLD 1: eventos_extremos_por_cidade_ano
  Registros: {stats_gold1['total_registros']}
  Cidades: {stats_gold1['total_cidades']}
  Anos: {stats_gold1['total_anos']}
  Total dias calor extremo: {stats_gold1['total_dias_calor']}
  Total dias chuva forte: {stats_gold1['total_dias_chuva']}
""")

# Estatísticas da Gold 2
stats_gold2 = spark.sql("""
    SELECT 
        COUNT(*) as total_registros,
        SUM(total_dias_calor_extremo) as total_dias_calor,
        SUM(total_dias_chuva_forte) as total_dias_chuva,
        SUM(total_eventos_extremos) as total_eventos
    FROM clima.gold.ranking_cidades_extremos
""").collect()[0]

print(f"""
GOLD 2: ranking_cidades_extremos
  Registros: {stats_gold2['total_registros']}
  Total dias calor extremo: {stats_gold2['total_dias_calor']}
  Total dias chuva forte: {stats_gold2['total_dias_chuva']}
  Total eventos extremos: {stats_gold2['total_eventos']}
""")

# Top 5 cidades com mais eventos extremos
print("\nTOP 5 CIDADES COM MAIS EVENTOS EXTREMOS:")
spark.sql("""
    SELECT 
        cidade,
        total_dias_calor_extremo,
        total_dias_chuva_forte,
        total_eventos_extremos
    FROM clima.gold.ranking_cidades_extremos
    ORDER BY total_eventos_extremos DESC
    LIMIT 5
""").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Validação Final

# COMMAND ----------
print("\n" + "="*60)
print("VALIDAÇÃO FINAL - TODAS AS CONFERÊNCIAS")
print("="*60)

conferencias = [
    ("Contagem (cidade, ano)", count_silver_cidade_ano == count_gold1),
    ("Dias calor extremo", dias_calor_silver == dias_calor_gold1),
    ("Dias chuva forte", dias_chuva_silver == dias_chuva_gold1),
    ("Precipitação total", abs(precip_silver - precip_gold1) < 0.01),
    ("Contagem cidades", cidades_silver == cidades_gold2),
    ("Totais Gold 2 vs Gold 1", 
     eventos_gold1['total_calor'] == eventos_gold2['total_calor'] and
     eventos_gold1['total_chuva'] == eventos_gold2['total_chuva'])
]

todas_ok = True
for nome, resultado in conferencias:
    status = "OK" if resultado else "FALHOU"
    print(f"  {nome}: {status}")
    if not resultado:
        todas_ok = False

print("\n" + "="*60)
if todas_ok:
    print("TODAS AS CONFERÊNCIAS PASSARAM")
    print("Tabelas Gold prontas para consumo")
else:
    print("ALGUMAS CONFERÊNCIAS FALHARAM")
    print("Revisar processamento")
print("="*60)