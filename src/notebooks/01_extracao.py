# Databricks notebook source
# ============================================================
# EXTRAÇÃO: API Open-Meteo - Dados Climáticos Históricos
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
import requests
from datetime import datetime, timedelta
import json
from pyspark.sql import SparkSession

# Obter parâmetro do widget
cidade_selecionada = dbutils.widgets.get("cidade")

# Coordenadas das capitais brasileiras (latitude, longitude)
coordenadas_capitais = {
    "São Paulo": (-23.5505, -46.6333),
    "Rio de Janeiro": (-22.9068, -43.1729),
    "Belo Horizonte": (-19.9167, -43.9345),
    "Brasília": (-15.7939, -47.8828),
    "Salvador": (-12.9714, -38.5014),
    "Fortaleza": (-3.7172, -38.5433),
    "Manaus": (-3.1190, -60.0217),
    "Curitiba": (-25.4284, -49.2733),
    "Recife": (-8.0476, -34.8770),
    "Porto Alegre": (-30.0346, -51.2177),
    "Belém": (-1.4558, -48.5039),
    "Goiânia": (-16.6869, -49.2648),
    "Guarulhos": (-23.4538, -46.5333),
    "Campinas": (-22.9099, -47.0626),
    "São Luís": (-2.5387, -44.2825),
    "Maceió": (-9.6658, -35.7353),
    "Natal": (-5.7945, -35.2110),
    "Campo Grande": (-20.4697, -54.6201),
    "João Pessoa": (-7.1195, -34.8450),
    "Teresina": (-5.0892, -42.8019),
    "São Bernardo do Campo": (-23.6914, -46.5646),
    "Nova Iguaçu": (-22.7592, -43.4511),
    "Cuiabá": (-15.6014, -56.0979),
    "Florianópolis": (-27.5954, -48.5480),
    "Aracaju": (-10.9472, -37.0731),
    "Vitória": (-20.3155, -40.3128),
    "Macapá": (0.0349, -51.0694)
}

# Período de análise
data_inicio = "2023-01-01"
data_fim = "2025-12-31"

# Calcular dias esperados no período
from datetime import datetime
dt_inicio = datetime.strptime(data_inicio, "%Y-%m-%d")
dt_fim = datetime.strptime(data_fim, "%Y-%m-%d")
dias_esperados = (dt_fim - dt_inicio).days + 1

print(f"Cidade selecionada: {cidade_selecionada}")
print(f"Período: {data_inicio} a {data_fim}")
print(f"Dias esperados: {dias_esperados}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Extrair Dados da API Open-Meteo

# COMMAND ----------
# Obter coordenadas da cidade
if cidade_selecionada not in coordenadas_capitais:
    raise ValueError(f"Cidade '{cidade_selecionada}' não encontrada no dicionário de coordenadas")

latitude, longitude = coordenadas_capitais[cidade_selecionada]

# Montar URL da API Open-Meteo (archive endpoint)
url = "https://archive-api.open-meteo.com/v1/archive"
params = {
    "latitude": latitude,
    "longitude": longitude,
    "start_date": data_inicio,
    "end_date": data_fim,
    "daily": "temperature_2m_max,precipitation_sum,weather_code",
    "timezone": "America/Sao_Paulo"
}

print(f"Chamando API para {cidade_selecionada} ({latitude}, {longitude})...")

# Fazer requisição
response = requests.get(url, params=params)

if response.status_code != 200:
    raise Exception(f"Erro na API: {response.status_code} - {response.text}")

dados_json = response.json()
print("Dados extraídos com sucesso")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Conferir Quantidade de Dias Recebidos

# COMMAND ----------
# Contar dias recebidos
dias_recebidos = len(dados_json.get("daily", {}).get("time", []))

print(f"\nCONFERÊNCIA DE DADOS:")
print(f"   Dias esperados: {dias_esperados}")
print(f"   Dias recebidos: {dias_recebidos}")
print(f"   Diferença: {dias_recebidos - dias_esperados}")

# Validar se recebemos todos os dias
if dias_recebidos == dias_esperados:
    print("   Status: Todos os dias foram recebidos")
elif dias_recebidos < dias_esperados:
    print(f"   ATENÇÃO: Faltam {dias_esperados - dias_recebidos} dias")
else:
    print(f"   ATENÇÃO: Recebemos {dias_recebidos - dias_esperados} dias a mais que o esperado")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Enriquecer JSON com Metadados

# COMMAND ----------
# Adicionar metadados ao JSON
dados_enriquecidos = {
    "cidade": cidade_selecionada,
    "latitude": latitude,
    "longitude": longitude,
    "data_extracao": datetime.now().isoformat(),
    "periodo_inicio": data_inicio,
    "periodo_fim": data_fim,
    "dias_esperados": dias_esperados,
    "dias_recebidos": dias_recebidos,
    "dados_climaticos": dados_json
}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gravar JSON no Volume

# COMMAND ----------
# Criar caminho da pasta da cidade
cidade_normalizada = cidade_selecionada.replace(" ", "_").lower()
pasta_cidade = f"/Volumes/clima/bronze/landing/{cidade_normalizada}"

# Criar pasta se não existir (dbutils cria automaticamente ao gravar)
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
nome_arquivo = f"clima_{timestamp}.json"
caminho_completo = f"{pasta_cidade}/{nome_arquivo}"

# Gravar arquivo JSON
dbutils.fs.put(
    caminho_completo,
    json.dumps(dados_enriquecidos, indent=2, ensure_ascii=False),
    overwrite=True
)

print(f"\nArquivo gravado com sucesso")
print(f"   Caminho: {caminho_completo}")
print(f"   Tamanho: {len(json.dumps(dados_enriquecidos))} bytes")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Listar Arquivos da Cidade

# COMMAND ----------
# Listar todos os arquivos da cidade
try:
    arquivos = dbutils.fs.ls(pasta_cidade)
    print(f"\nArquivos em {pasta_cidade}:")
    for arquivo in arquivos:
        print(f"   - {arquivo.name} ({arquivo.size} bytes)")
except Exception as e:
    print(f"   (Primeira extração para esta cidade)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Resumo da Extração

# COMMAND ----------
print(f"""
{'='*60}
RESUMO DA EXTRAÇÃO
{'='*60}
Cidade: {cidade_selecionada}
Coordenadas: {latitude}, {longitude}
Período: {data_inicio} a {data_fim}
Dias esperados: {dias_esperados}
Dias recebidos: {dias_recebidos}
{'Status: COMPLETO' if dias_recebidos == dias_esperados else 'Status: INCOMPLETO'}
Arquivo: {caminho_completo}
Timestamp: {timestamp}
{'='*60}
""")