# Lakehouse Clima: eventos extremos nas capitais brasileiras

Lakehouse no Databricks Free Edition que leva dados históricos da API Open-Meteo da landing até a Gold, com Job descrito em Databricks Asset Bundles.

## Pergunta de negócio

**Quais capitais brasileiras tiveram mais dias de calor extremo e de chuva forte, e como isso mudou por ano?**

- **Calor extremo:** temperatura máxima acima de 35 °C
- **Chuva forte:** precipitação diária acima de 50 mm

## Fonte de dados

- **API:** [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
- **Endpoint:** `https://archive-api.open-meteo.com/v1/archive`
- **Autenticação:** não requer chave
- **Período:** 2023-01-01 a 2025-12-31 (1.096 dias)
- **Cobertura:** 27 capitais
- **Variáveis:** `temperature_2m_max`, `precipitation_sum`, `weather_code`

## Arquitetura

```text
clima (catálogo)
├── bronze
│   ├── landing (volume)
│   │   └── {cidade}/clima_{timestamp}.json
│   └── clima_{cidade}          (27 tabelas)
├── silver
│   └── clima_diario
└── gold
    ├── eventos_extremos_por_cidade_ano
    └── ranking_cidades_extremos
```

## Principais decisões

| Tema | Decisão |
|---|---|
| Grão (Bronze e Silver) | 1 linha por cidade e dia |
| Chave | `(cidade, data)` |
| Versão | `data_extracao_arquivo`, pois não há na extração um campo de última atualização do registro |
| Atualização no MERGE | Somente se a extração for mais nova **e** algum valor tiver mudado |
| Escopo | 27 capitais, 2023 a 2025, apenas linhas que passam nas regras de qualidade |
| Fatia da API | Cidade, recebida pelo widget `cidade` |

Como a versão é uma data (sem hora), uma nova extração feita no mesmo dia não atualiza linhas já carregadas.

## Camadas

### Landing

- Caminho: `/Volumes/clima/bronze/landing/{cidade}/`
- Resposta bruta da API em JSON, com metadados da extração
- Conferência: dias recebidos contra os 1.096 esperados

### Bronze

- Uma tabela Delta por cidade: `clima.bronze.clima_{cidade}`
- Um único notebook parametrizado; pasta e tabela saem do parâmetro
- MERGE pela chave, sem duplicar linhas em novas execuções

### Silver

- Tabela `clima.silver.clima_diario`, com schema explícito e comentários nas colunas
- Consolida as 27 tabelas Bronze e converte os tipos
- Acrescenta `ano`, `mes` e `dia`

### Gold

Tabelas recriadas com `CREATE OR REPLACE`.

| Tabela | Grão | Linhas esperadas | Responde |
|---|---|---|---|
| `eventos_extremos_por_cidade_ano` | cidade e ano | 81 | Como os eventos mudaram por ano? |
| `ranking_cidades_extremos` | cidade | 27 | Quais capitais tiveram mais eventos? |

## Qualidade de dados (Silver)

| Regra | Condição | Violações | Ação |
|---|---|---|---|
| Temperatura plausível | `-20 <= temperatura_max <= 50` | PREENCHER | Linha não entra na Silver |
| Precipitação não negativa | `precipitacao >= 0` | PREENCHER | Linha não entra na Silver |
| Campos obrigatórios | `cidade`, `data`, `temperatura_max`, `precipitacao` não nulos | PREENCHER | Linha não entra na Silver |

## Conferências

| Conferência | Resultado |
|---|---|
| Landing contra API (dias por cidade) | PREENCHER |
| Linhas na Bronze | PREENCHER |
| Linhas na Silver | PREENCHER |
| Silver contra Bronze (contagem e somas) | PREENCHER |
| Gold contra Silver (contagens e somas) | PREENCHER |
| Linhas alteradas no segundo MERGE | PREENCHER |

## Pipeline

```text
extracao (por cidade) -> bronze (por cidade) -> silver -> gold
```

| Notebook | Função |
|---|---|
| `01_extracao.py` | Extrai da API e grava na landing |
| `02_bronze.py` | Carrega o JSON mais recente na Bronze |
| `03_analise_exploratoria.py` | Perfil do dado para definir as regras (fora do Job) |
| `04_silver.py` | Aplica a qualidade e faz o MERGE |
| `05_gold.py` | Cria as tabelas Gold e faz as conferências |

## Estrutura do repositório

```text
lakehouse-clima/
├── .gitignore
├── README.md
├── databricks.yml
├── resources/
│   └── jobs.yml
├── setup/
│   └── 00_setup_catalog.sql
└── src/
    └── notebooks/
        ├── 01_extracao.py
        ├── 02_bronze.py
        ├── 03_analise_exploratoria.py
        ├── 04_silver.py
        └── 05_gold.py
```

## Como executar

1. Execute `setup/00_setup_catalog.sql` uma vez, para criar o catálogo, os schemas e o volume.
2. Faça o deploy e rode o Job, pela interface do Databricks ou pela CLI:

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run pipeline_clima
```

## Exemplos de consulta

```sql
-- Capitais com mais dias de calor extremo
SELECT cidade, total_dias_calor_extremo, ranking_calor
FROM clima.gold.ranking_cidades_extremos
ORDER BY ranking_calor
LIMIT 10;

-- Capitais com mais dias de chuva forte
SELECT cidade, total_dias_chuva_forte, ranking_chuva
FROM clima.gold.ranking_cidades_extremos
ORDER BY ranking_chuva
LIMIT 10;

-- Evolução por ano
SELECT cidade, ano, dias_calor_extremo, dias_chuva_forte
FROM clima.gold.eventos_extremos_por_cidade_ano
ORDER BY cidade, ano;
```

## Créditos

Dados climáticos da [Open-Meteo](https://open-meteo.com/), sob licença CC BY 4.0. Projeto acadêmico.