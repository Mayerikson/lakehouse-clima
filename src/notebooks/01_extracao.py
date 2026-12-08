# Databricks notebook source
# MAGIC %md
# MAGIC # Extração — Open-Meteo
# MAGIC
# MAGIC A cidade e o período chegam pelos parâmetros do Job. O valor TODAS percorre as 27 capitais.

# COMMAND ----------

from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import urlopen
import json
import unicodedata

# COMMAND ----------

CIDADES = {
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
    "Porto Velho": (-8.7608, -63.8999),
    "Rio Branco": (-9.9754, -67.8249),
    "Boa Vista": (2.8235, -60.6758),
    "Palmas": (-10.1840, -48.3336),
    "São Luís": (-2.5387, -44.2825),
    "Maceió": (-9.6658, -35.7353),
    "Natal": (-5.7945, -35.2110),
    "Campo Grande": (-20.4697, -54.6201),
    "João Pessoa": (-7.1195, -34.8450),
    "Teresina": (-5.0892, -42.8019),
    "Cuiabá": (-15.6014, -56.0979),
    "Florianópolis": (-27.5954, -48.5480),
    "Aracaju": (-10.9472, -37.0731),
    "Vitória": (-20.3155, -40.3128),
    "Macapá": (0.0349, -51.0694),
}

dbutils.widgets.dropdown("cidade", "TODAS", ["TODAS"] + list(CIDADES), "Cidade")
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


def extrair_cidade(cidade):
    if cidade not in CIDADES:
        raise ValueError(f"Cidade não cadastrada: {cidade}")

    inicio = datetime.strptime(data_inicio, "%Y-%m-%d").date()
    fim = datetime.strptime(data_fim, "%Y-%m-%d").date()
    if fim < inicio:
        raise ValueError("A data final precisa ser igual ou posterior à data inicial.")

    dias_esperados = (fim - inicio).days + 1
    latitude, longitude = CIDADES[cidade]

    parametros = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": data_inicio,
        "end_date": data_fim,
        "daily": "temperature_2m_max,precipitation_sum,weather_code",
        "timezone": "America/Sao_Paulo",
    }
    url = "https://archive-api.open-meteo.com/v1/archive?" + urlencode(parametros)

    try:
        with urlopen(url, timeout=90) as resposta:
            dados_api = json.loads(resposta.read().decode("utf-8"))
    except Exception as erro:
        raise RuntimeError(f"Falha ao consultar a Open-Meteo para {cidade}: {erro}") from erro

    diario = dados_api.get("daily") or {}
    datas = diario.get("time") or []
    dias_recebidos = len(datas)

    for campo in ("temperature_2m_max", "precipitation_sum", "weather_code"):
        if len(diario.get(campo) or []) != dias_recebidos:
            raise ValueError(f"A API retornou arrays com tamanhos diferentes para {cidade}: {campo}.")

    if dias_recebidos != dias_esperados:
        raise ValueError(
            f"{cidade}: esperados {dias_esperados} dias, recebidos {dias_recebidos}. "
            "A extração foi interrompida para não gravar uma carga incompleta."
        )

    extraido_em = datetime.now(timezone.utc)
    arquivo = {
        "cidade": cidade,
        "latitude": latitude,
        "longitude": longitude,
        "data_extracao": extraido_em.isoformat(timespec="seconds"),
        "periodo_inicio": data_inicio,
        "periodo_fim": data_fim,
        "dias_esperados": dias_esperados,
        "dias_recebidos": dias_recebidos,
        "dados_climaticos": dados_api,
    }

    pasta = f"/Volumes/clima/bronze/landing/{normalizar_nome(cidade)}"
    dbutils.fs.mkdirs(pasta)

    identificador = extraido_em.strftime("%Y%m%dT%H%M%S%fZ")
    caminho = f"{pasta}/clima_{identificador}.json"
    conteudo = json.dumps(arquivo, ensure_ascii=False, separators=(",", ":"))
    dbutils.fs.put(caminho, conteudo, overwrite=False)

    # A conferência é feita novamente sobre o arquivo que ficou na landing.
    arquivo_lido = json.loads(dbutils.fs.head(caminho, max_bytes=1_000_000))
    dias_landing = len(arquivo_lido["dados_climaticos"]["daily"]["time"])

    if dias_landing != dias_recebidos:
        raise RuntimeError(
            f"{cidade}: a landing recebeu {dias_landing} dias, mas a API retornou {dias_recebidos}."
        )

    print(f"{cidade}: {dias_landing}/{dias_esperados} dias conferidos. Arquivo: {caminho}")


if cidade_param.upper() == "TODAS":
    cidades_selecionadas = list(CIDADES)
else:
    if cidade_param not in CIDADES:
        raise ValueError(f"Use TODAS ou escolha uma das cidades disponíveis: {cidade_param}")
    cidades_selecionadas = [cidade_param]

for cidade_atual in cidades_selecionadas:
    extrair_cidade(cidade_atual)
