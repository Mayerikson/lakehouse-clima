# Databricks notebook source
# ============================================================
# SILVER: Limpeza, Validação e Consolidação
# ============================================================

# COMMAND ----------
# MAGIC %md
# MAGIC ## Importar Bibliotecas

# COMMAND ----------
from pyspark.sql.functions import col, year, month, dayofmonth, current_timestamp, lit, when, count, sum as spark_sum

# COMMAND ----------
# MAGIC %md
# MAGIC ## Listar e Consolidar Tabelas Bronze

# COMMAND ----------
# Listar todas as tabelas bronze
tabelas_bronze = spark.sql("""
    SELECT table_name 
    FROM clima.information_schema.tables 
    WHERE table_schema = 'bronze' 
      AND table_name LIKE 'clima_%'
    ORDER BY table_name
""").collect()

print(f"Tabelas bronze encontradas: {len(tabelas_bronze)}")

# Unir todas as tabelas bronze
dfs = []
for tabela in tabelas_bronze:
    nome_tabela = f"clima.bronze.{tabela['table_name']}"
    df = spark.table(nome_tabela)
    dfs.append(df)

df_bronze_consolidado = dfs[0]
for df in dfs[1:]:
    df_bronze_consolidado = df_bronze_consolidado.union(df)

total_bronze = df_bronze_consolidado.count()
print(f"Total de registros na Bronze: {total_bronze}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Aplicar Regras de Data Quality

# COMMAND ----------
print("="*60)
print("APLICANDO REGRAS DE DATA QUALITY")
print("="*60)

# Criar coluna de flag de qualidade
df_com_flags = df_bronze_consolidado.withColumn("flag_qualidade", lit("VALIDO"))

# REGRA 1: Temperatura dentro de faixa realista (-20°C a 50°C)
violacao_temp = df_com_flags.filter(
    (col("temperatura_max") < -20) | (col("temperatura_max") > 50)
).count()
print(f"\nREGRA 1 - Temperatura fora da faixa (-20 a 50°C): {violacao_temp} violações")

df_com_flags = df_com_flags.withColumn(
    "flag_qualidade",
    when(
        (col("temperatura_max") < -20) | (col("temperatura_max") > 50),
        lit("REJEITADO_TEMPERATURA")
    ).otherwise(col("flag_qualidade"))
)

# REGRA 2: Precipitação não-negativa
violacao_precip = df_com_flags.filter(col("precipitacao") < 0).count()
print(f"REGRA 2 - Precipitação negativa: {violacao_precip} violações")

df_com_flags = df_com_flags.withColumn(
    "flag_qualidade",
    when(
        col("precipitacao") < 0,
        lit("REJEITADO_PRECIPITACAO")
    ).otherwise(col("flag_qualidade"))
)

# REGRA 3: Campos obrigatórios não-nulos
violacao_nulos = df_com_flags.filter(
    col("cidade").isNull() | 
    col("data").isNull() | 
    col("temperatura_max").isNull() | 
    col("precipitacao").isNull()
).count()
print(f"REGRA 3 - Campos obrigatórios nulos: {violacao_nulos} violações")

df_com_flags = df_com_flags.withColumn(
    "flag_qualidade",
    when(
        col("cidade").isNull() | 
        col("data").isNull() | 
        col("temperatura_max").isNull() | 
        col("precipitacao").isNull(),
        lit("REJEITADO_NULOS")
    ).otherwise(col("flag_qualidade"))
)

# Resumo das violações
print("\n" + "="*60)
print("RESUMO DAS VIOLAÇÕES")
print("="*60)
df_com_flags.groupBy("flag_qualidade").count().orderBy("flag_qualidade").show()

# AÇÃO: Filtrar apenas registros válidos
df_validos = df_com_flags.filter(col("flag_qualidade") == "VALIDO")
total_validos = df_validos.count()
total_rejeitados = total_bronze - total_validos

print(f"\nRegistros válidos: {total_validos}")
print(f"Registros rejeitados: {total_rejeitados}")
print(f"Taxa de aprovação: {(total_validos/total_bronze)*100:.2f}%")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Enriquecer Dados para Silver

# COMMAND ----------
# Adicionar colunas derivadas e de controle
df_silver_prep = df_validos.select(
    col("cidade"),
    col("latitude"),
    col("longitude"),
    col("data"),
    year("data").alias("ano"),
    month("data").alias("mes"),
    dayofmonth("data").alias("dia"),
    col("temperatura_max"),
    col("precipitacao"),
    col("codigo_tempo"),
    col("data_extracao_arquivo"),
    current_timestamp().alias("data_carga_silver")
)

print(f"Registros preparados para Silver: {df_silver_prep.count()}")
df_silver_prep.show(5)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Criar Tabela Silver com Schema Explícito

# COMMAND ----------
# Criar tabela Silver se não existir
spark.sql("""
CREATE TABLE IF NOT EXISTS clima.silver.clima_diario (
    cidade STRING COMMENT 'Nome da capital brasileira',
    latitude DOUBLE COMMENT 'Latitude da cidade em graus decimais',
    longitude DOUBLE COMMENT 'Longitude da cidade em graus decimais',
    data DATE COMMENT 'Data da observação climática',
    ano INT COMMENT 'Ano extraído da data',
    mes INT COMMENT 'Mês extraído da data (1-12)',
    dia INT COMMENT 'Dia do mês extraído da data (1-31)',
    temperatura_max DOUBLE COMMENT 'Temperatura máxima do dia em graus Celsius',
    precipitacao DOUBLE COMMENT 'Precipitação total do dia em milímetros',
    codigo_tempo INT COMMENT 'Código WMO do tempo (weather code)',
    data_extracao_arquivo DATE COMMENT 'Data de extração do arquivo fonte (controle de versão)',
    data_carga_silver TIMESTAMP COMMENT 'Timestamp da carga na camada Silver'
)
USING DELTA
COMMENT 'Tabela Silver consolidada com dados climáticos diários validados de todas as capitais brasileiras. Grão: 1 linha por cidade e dia.'
""")

print("Tabela clima.silver.clima_diario criada/verificada")

# COMMAND ----------
# MAGIC %md
# MAGIC ## MERGE 1: Carga Inicial

# COMMAND ----------
print("="*60)
print("EXECUTANDO MERGE 1 (Carga Inicial)")
print("="*60)

# Criar view temporária
df_silver_prep.createOrReplaceTempView("novos_dados_silver")

# Contar registros antes do MERGE
count_antes = spark.sql("SELECT COUNT(*) as total FROM clima.silver.clima_diario").collect()[0]['total']
print(f"Registros na Silver ANTES do MERGE 1: {count_antes}")

# Executar MERGE com lógica de versão
merge_result_1 = spark.sql("""
MERGE INTO clima.silver.clima_diario AS target
USING novos_dados_silver AS source
ON target.cidade = source.cidade 
   AND target.data = source.data
WHEN MATCHED AND (
    source.data_extracao_arquivo > target.data_extracao_arquivo
    AND (
        source.temperatura_max != target.temperatura_max OR
        source.precipitacao != target.precipitacao OR
        source.codigo_tempo != target.codigo_tempo
    )
) THEN
  UPDATE SET
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.ano = source.ano,
    target.mes = source.mes,
    target.dia = source.dia,
    target.temperatura_max = source.temperatura_max,
    target.precipitacao = source.precipitacao,
    target.codigo_tempo = source.codigo_tempo,
    target.data_extracao_arquivo = source.data_extracao_arquivo,
    target.data_carga_silver = source.data_carga_silver
WHEN NOT MATCHED THEN
  INSERT (
    cidade, latitude, longitude, data, ano, mes, dia,
    temperatura_max, precipitacao, codigo_tempo,
    data_extracao_arquivo, data_carga_silver
  )
  VALUES (
    source.cidade, source.latitude, source.longitude, source.data,
    source.ano, source.mes, source.dia,
    source.temperatura_max, source.precipitacao, source.codigo_tempo,
    source.data_extracao_arquivo, source.data_carga_silver
  )
""")

# Contar registros depois do MERGE
count_depois_1 = spark.sql("SELECT COUNT(*) as total FROM clima.silver.clima_diario").collect()[0]['total']
print(f"Registros na Silver DEPOIS do MERGE 1: {count_depois_1}")
print(f"Registros inseridos/atualizados: {count_depois_1 - count_antes}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## MERGE 2: Teste de Idempotência (Deve Alterar 0 Linhas)

# COMMAND ----------
print("\n" + "="*60)
print("EXECUTANDO MERGE 2 (Teste de Idempotência)")
print("="*60)

# Recriar a view temporária com os mesmos dados
df_silver_prep.createOrReplaceTempView("novos_dados_silver")

# Contar registros antes do MERGE 2
count_antes_2 = spark.sql("SELECT COUNT(*) as total FROM clima.silver.clima_diario").collect()[0]['total']
print(f"Registros na Silver ANTES do MERGE 2: {count_antes_2}")

# Executar o mesmo MERGE novamente
merge_result_2 = spark.sql("""
MERGE INTO clima.silver.clima_diario AS target
USING novos_dados_silver AS source
ON target.cidade = source.cidade 
   AND target.data = source.data
WHEN MATCHED AND (
    source.data_extracao_arquivo > target.data_extracao_arquivo
    AND (
        source.temperatura_max != target.temperatura_max OR
        source.precipitacao != target.precipitacao OR
        source.codigo_tempo != target.codigo_tempo
    )
) THEN
  UPDATE SET
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.ano = source.ano,
    target.mes = source.mes,
    target.dia = source.dia,
    target.temperatura_max = source.temperatura_max,
    target.precipitacao = source.precipitacao,
    target.codigo_tempo = source.codigo_tempo,
    target.data_extracao_arquivo = source.data_extracao_arquivo,
    target.data_carga_silver = source.data_carga_silver
WHEN NOT MATCHED THEN
  INSERT (
    cidade, latitude, longitude, data, ano, mes, dia,
    temperatura_max, precipitacao, codigo_tempo,
    data_extracao_arquivo, data_carga_silver
  )
  VALUES (
    source.cidade, source.latitude, source.longitude, source.data,
    source.ano, source.mes, source.dia,
    source.temperatura_max, source.precipitacao, source.codigo_tempo,
    source.data_extracao_arquivo, source.data_carga_silver
  )
""")

# Contar registros depois do MERGE 2
count_depois_2 = spark.sql("SELECT COUNT(*) as total FROM clima.silver.clima_diario").collect()[0]['total']
print(f"Registros na Silver DEPOIS do MERGE 2: {count_depois_2}")
print(f"Registros inseridos/atualizados: {count_depois_2 - count_antes_2}")

if count_depois_2 == count_antes_2:
    print("\nCOMPROVADO: O segundo MERGE alterou 0 linhas (idempotência garantida)")
else:
    print("\nALERTA: O segundo MERGE alterou linhas (verificar lógica)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferência: Silver vs Bronze

# COMMAND ----------
print("\n" + "="*60)
print("CONFERÊNCIA: SILVER vs BRONZE")
print("="*60)

# Somas da Bronze (apenas registros válidos)
soma_bronze = df_validos.agg(
    spark_sum("temperatura_max").alias("soma_temp_bronze"),
    spark_sum("precipitacao").alias("soma_precip_bronze"),
    count("*").alias("count_bronze")
).collect()[0]

# Somas da Silver
soma_silver = spark.sql("""
    SELECT 
        SUM(temperatura_max) as soma_temp_silver,
        SUM(precipitacao) as soma_precip_silver,
        COUNT(*) as count_silver
    FROM clima.silver.clima_diario
""").collect()[0]

print(f"\nCONTAGEM:")
print(f"  Bronze (válidos): {soma_bronze['count_bronze']}")
print(f"  Silver: {soma_silver['count_silver']}")
print(f"  Diferença: {soma_silver['count_silver'] - soma_bronze['count_bronze']}")

print(f"\nSOMA TEMPERATURA MÁXIMA:")
print(f"  Bronze: {soma_bronze['soma_temp_bronze']:.2f} °C")
print(f"  Silver: {soma_silver['soma_temp_silver']:.2f} °C")
print(f"  Diferença: {abs(soma_silver['soma_temp_silver'] - soma_bronze['soma_temp_bronze']):.2f} °C")

print(f"\nSOMA PRECIPITAÇÃO:")
print(f"  Bronze: {soma_bronze['soma_precip_bronze']:.2f} mm")
print(f"  Silver: {soma_silver['soma_precip_silver']:.2f} mm")
print(f"  Diferença: {abs(soma_silver['soma_precip_silver'] - soma_bronze['soma_precip_bronze']):.2f} mm")

# Validar se as somas batem
if (soma_bronze['count_bronze'] == soma_silver['count_silver'] and
    abs(soma_bronze['soma_temp_bronze'] - soma_silver['soma_temp_silver']) < 0.01 and
    abs(soma_bronze['soma_precip_bronze'] - soma_silver['soma_precip_silver']) < 0.01):
    print("\nCONFERÊNCIA: OK - Somas da Silver batem com a Bronze")
else:
    print("\nCONFERÊNCIA: DIVERGÊNCIA - Verificar processamento")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Amostra dos Dados Silver

# COMMAND ----------
print("\n" + "="*60)
print("AMOSTRA DOS DADOS SILVER")
print("="*60)

spark.sql("""
    SELECT 
        cidade,
        data,
        ano,
        mes,
        temperatura_max,
        precipitacao,
        codigo_tempo
    FROM clima.silver.clima_diario
    ORDER BY data DESC, cidade
    LIMIT 10
""").show(truncate=False)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Resumo Final

# COMMAND ----------
print("\n" + "="*60)
print("RESUMO FINAL DA CARGA SILVER")
print("="*60)

resumo = spark.sql("""
    SELECT 
        COUNT(DISTINCT cidade) as total_cidades,
        COUNT(*) as total_registros,
        MIN(data) as data_inicio,
        MAX(data) as data_fim,
        COUNT(DISTINCT data) as dias_distintos,
        ROUND(AVG(temperatura_max), 2) as temp_media,
        ROUND(AVG(precipitacao), 2) as precip_media
    FROM clima.silver.clima_diario
""").collect()[0]

print(f"""
Total de cidades: {resumo['total_cidades']}
Total de registros: {resumo['total_registros']}
Período: {resumo['data_inicio']} a {resumo['data_fim']}
Dias distintos: {resumo['dias_distintos']}
Temperatura média: {resumo['temp_media']} °C
Precipitação média: {resumo['precip_media']} mm

REGRAS DE QUALIDADE APLICADAS:
  1. Temperatura válida (-20 a 50°C): {violacao_temp} rejeitados
  2. Precipitação não-negativa: {violacao_precip} rejeitados
  3. Campos obrigatórios: {violacao_nulos} rejeitados
  Total rejeitado: {total_rejeitados}
  Taxa de aprovação: {(total_validos/total_bronze)*100:.2f}%

IDEMPOTÊNCIA:
  MERGE 1: {count_depois_1 - count_antes} registros inseridos
  MERGE 2: {count_depois_2 - count_antes_2} registros alterados (esperado: 0)
""")