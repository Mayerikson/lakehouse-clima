# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — tabelas para responder à pergunta do projeto
# MAGIC
# MAGIC Calor extremo foi definido como máxima diária acima de 35 °C. Chuva forte foi definida como precipitação diária acima de 50 mm.

# COMMAND ----------

# O Job compartilha estes parâmetros com todas as tarefas de notebook.
dbutils.widgets.text("cidade", "TODAS", "Cidade")
dbutils.widgets.text("cidade_execucao", "TODAS", "Cidade do Job")
dbutils.widgets.text("data_inicio", "2023-01-01", "Data inicial")
dbutils.widgets.text("data_fim", "2025-12-31", "Data final")

from pyspark.sql.functions import col

total_silver = spark.table("clima.silver.clima_diario").count()
if total_silver == 0:
    raise RuntimeError("A Silver está vazia. Execute a etapa Silver antes da Gold.")

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE TABLE clima.gold.eventos_extremos_por_cidade_ano
    USING DELTA
    COMMENT 'Contagem anual de dias de calor extremo e chuva forte por capital.'
    AS
    SELECT
        cidade,
        ano,
        SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END) AS dias_calor_extremo,
        SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END) AS dias_chuva_forte,
        SUM(
            CASE
                WHEN temperatura_max > 35 OR precipitacao > 50 THEN 1
                ELSE 0
            END
        ) AS dias_com_evento_extremo,
        COUNT(*) AS total_dias_observados,
        MAX(temperatura_max) AS temperatura_maxima_ano,
        SUM(precipitacao) AS precipitacao_total_ano
    FROM clima.silver.clima_diario
    GROUP BY cidade, ano
""")

# COMMAND ----------

spark.sql("""
    CREATE OR REPLACE TABLE clima.gold.ranking_cidades_extremos
    USING DELTA
    COMMENT 'Ranking das capitais por dias de calor extremo, chuva forte e eventos extremos no período.'
    AS
    WITH resumo AS (
        SELECT
            cidade,
            SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END) AS total_dias_calor_extremo,
            SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END) AS total_dias_chuva_forte,
            SUM(
                CASE
                    WHEN temperatura_max > 35 OR precipitacao > 50 THEN 1
                    ELSE 0
                END
            ) AS total_dias_com_evento_extremo,
            MAX(temperatura_max) AS temperatura_maxima_absoluta,
            MAX(precipitacao) AS precipitacao_maxima_diaria,
            SUM(precipitacao) AS precipitacao_total_periodo
        FROM clima.silver.clima_diario
        GROUP BY cidade
    )
    SELECT
        cidade,
        total_dias_calor_extremo,
        total_dias_chuva_forte,
        total_dias_com_evento_extremo,
        temperatura_maxima_absoluta,
        precipitacao_maxima_diaria,
        precipitacao_total_periodo,
        RANK() OVER (ORDER BY total_dias_calor_extremo DESC) AS ranking_calor,
        RANK() OVER (ORDER BY total_dias_chuva_forte DESC) AS ranking_chuva,
        RANK() OVER (ORDER BY total_dias_com_evento_extremo DESC) AS ranking_eventos
    FROM resumo
""")

# COMMAND ----------

grupos_silver = spark.sql("""
    SELECT COUNT(*) AS total
    FROM (
        SELECT cidade, ano
        FROM clima.silver.clima_diario
        GROUP BY cidade, ano
    )
""").first()["total"]

linhas_gold_ano = spark.table("clima.gold.eventos_extremos_por_cidade_ano").count()

calor_silver = spark.sql("""
    SELECT COALESCE(SUM(CASE WHEN temperatura_max > 35 THEN 1 ELSE 0 END), 0) AS total
    FROM clima.silver.clima_diario
""").first()["total"]

calor_gold = spark.sql("""
    SELECT COALESCE(SUM(dias_calor_extremo), 0) AS total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").first()["total"]

chuva_silver = spark.sql("""
    SELECT COALESCE(SUM(CASE WHEN precipitacao > 50 THEN 1 ELSE 0 END), 0) AS total
    FROM clima.silver.clima_diario
""").first()["total"]

chuva_gold = spark.sql("""
    SELECT COALESCE(SUM(dias_chuva_forte), 0) AS total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").first()["total"]

precip_silver = spark.sql("""
    SELECT COALESCE(SUM(precipitacao), 0) AS total
    FROM clima.silver.clima_diario
""").first()["total"]

precip_gold = spark.sql("""
    SELECT COALESCE(SUM(precipitacao_total_ano), 0) AS total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").first()["total"]

eventos_silver = spark.sql("""
    SELECT COALESCE(
        SUM(CASE WHEN temperatura_max > 35 OR precipitacao > 50 THEN 1 ELSE 0 END),
        0
    ) AS total
    FROM clima.silver.clima_diario
""").first()["total"]

eventos_gold_ano = spark.sql("""
    SELECT COALESCE(SUM(dias_com_evento_extremo), 0) AS total
    FROM clima.gold.eventos_extremos_por_cidade_ano
""").first()["total"]

cidades_silver = spark.sql("""
    SELECT COUNT(DISTINCT cidade) AS total
    FROM clima.silver.clima_diario
""").first()["total"]

cidades_gold = spark.table("clima.gold.ranking_cidades_extremos").count()

eventos_gold_ranking = spark.sql("""
    SELECT COALESCE(SUM(total_dias_com_evento_extremo), 0) AS total
    FROM clima.gold.ranking_cidades_extremos
""").first()["total"]

conferencias = [
    ("Grupos cidade/ano", grupos_silver == linhas_gold_ano),
    ("Dias de calor extremo", calor_silver == calor_gold),
    ("Dias de chuva forte", chuva_silver == chuva_gold),
    ("Precipitação acumulada", abs(precip_silver - precip_gold) < 0.01),
    ("Dias com pelo menos um evento extremo — Gold anual", eventos_silver == eventos_gold_ano),
    ("Quantidade de cidades", cidades_silver == cidades_gold),
    ("Dias com pelo menos um evento extremo — ranking", eventos_silver == eventos_gold_ranking),
]

for nome, resultado in conferencias:
    print(f"{nome}: {'OK' if resultado else 'DIVERGÊNCIA'}")

if not all(resultado for _, resultado in conferencias):
    raise RuntimeError("Uma ou mais conferências da Gold não fecharam com a Silver.")

# COMMAND ----------

display(
    spark.table("clima.gold.eventos_extremos_por_cidade_ano")
    .orderBy("cidade", "ano")
)

display(
    spark.table("clima.gold.ranking_cidades_extremos")
    .orderBy("ranking_eventos", "cidade")
)
