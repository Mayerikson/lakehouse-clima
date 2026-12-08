# Lakehouse Clima

Projeto de lakehouse no Databricks Free Edition usando a API histórica da Open-Meteo. A pergunta que orienta a análise é:

**Quais capitais brasileiras tiveram mais dias de calor extremo e de chuva forte entre 2023 e 2025?**

Para este projeto, considerei calor extremo quando a temperatura máxima diária passa de 35 °C e chuva forte quando a precipitação diária passa de 50 mm.

## Fonte

- API: Open-Meteo Historical Weather API
- Endpoint: https://archive-api.open-meteo.com/v1/archive
- Autenticação: não exige chave
- Período padrão: 01/01/2023 a 31/12/2025
- Variáveis: temperatura máxima, precipitação diária e código meteorológico WMO

A lista contém as 27 capitais brasileiras: São Paulo, Rio de Janeiro, Belo Horizonte, Brasília, Salvador, Fortaleza, Manaus, Curitiba, Recife, Porto Alegre, Belém, Goiânia, Porto Velho, Rio Branco, Boa Vista, Palmas, São Luís, Maceió, Natal, Campo Grande, João Pessoa, Teresina, Cuiabá, Florianópolis, Aracaju, Vitória e Macapá.

## Organização dos dados

O catálogo usado é clima. Nele ficam os schemas bronze, silver e gold.

- Landing: arquivos JSON separados por cidade em /Volumes/clima/bronze/landing/.
- Bronze: uma tabela Delta por cidade, criada pelo notebook parametrizado.
- Silver: tabela clima.silver.clima_diario, com uma linha por cidade e dia.
- Gold: duas tabelas, uma com os eventos por cidade e ano e outra com o ranking das cidades.

O notebook 03_analise_exploratoria.py fica fora do Job. Ele serve para olhar os dados Bronze antes de avaliar as regras de qualidade.

## Decisões do projeto

| Item | Decisão |
|---|---|
| Grão da Bronze e da Silver | Uma linha por cidade e dia |
| Chave do MERGE | cidade + data |
| Versão do registro | data_extracao_arquivo, derivada da data em que consultei a API |
| Motivo da versão | A resposta da API não fornece uma versão individual para cada observação; usei a data da extração como critério |
| Limitação da versão | Uma nova extração no mesmo dia não é considerada mais recente que a anterior |
| Parâmetro da API | Cidade; o valor TODAS processa as 27 capitais |
| Período padrão | 2023-01-01 até 2025-12-31 |

A data de extração é mantida na Bronze e na Silver. A condição do MERGE só atualiza um registro quando a versão recebida é posterior à que já está armazenada.

## Qualidade na Silver

O notebook 04 calcula as violações antes de gravar a tabela. As regras são:

1. Cidade e data precisam estar preenchidas.
2. A combinação cidade/data não pode se repetir.
3. Temperatura e precipitação precisam estar preenchidas.
4. A precipitação não pode ser negativa.
5. A data da observação não pode estar no futuro.

As contagens são exibidas separadamente. Uma mesma linha pode violar mais de uma regra, então a soma das violações individuais pode ser maior que o total de linhas rejeitadas. Linhas rejeitadas não entram na Silver; o notebook mostra os motivos encontrados.

## Job e parâmetros

O Job executa as etapas nesta ordem:

1. extração;
2. carga Bronze;
3. validação e MERGE na Silver;
4. criação e conferência da Gold.

Os parâmetros definidos no nível do Job são cidade_execucao, data_inicio e data_fim. O parâmetro cidade_execucao tem valor padrão TODAS. O Databricks disponibiliza os parâmetros do Job às tarefas de notebook como widgets com o mesmo nome; por isso, os notebooks de extração e Bronze leem cidade_execucao, data_inicio e data_fim diretamente.

Não usamos notebook_task.base_parameters junto com o bloco parameters do Job. O Databricks Bundles não permite essa combinação no mesmo Job. A decisão é manter os parâmetros no nível do Job e consumir os mesmos nomes nos widgets das tarefas. Assim, os valores podem ser alterados a cada execução sem duplicar configuração.

O Job não define job_clusters nem new_cluster porque o Free Edition trabalha com compute serverless. Os caminhos dos notebooks apontam para os arquivos .py do repositório.

## Preparar o catálogo

Antes do primeiro Job, abra o SQL Editor do Databricks e execute o conteúdo de setup/00_setup_catalog.sql. O script cria o catálogo, os três schemas e o volume landing.

Se você já executou a versão anterior e a tabela Silver contém municípios que não são capitais, execute uma vez `DROP TABLE IF EXISTS clima.silver.clima_diario;` antes da primeira execução completa com cidade_execucao=TODAS. A Silver será reconstruída a partir das tabelas Bronze das 27 capitais. As tabelas Bronze antigas ficam no catálogo, mas os notebooks corrigidos não as usam.

## Validar e executar

Com a CLI do Databricks autenticada no workspace:

    databricks bundle validate -t dev
    databricks bundle deploy -t dev
    databricks bundle run -t dev pipeline_clima -- --cidade_execucao=TODAS --data_inicio=2023-01-01 --data_fim=2025-12-31

Para testar apenas uma cidade, substitua TODAS pelo nome dela no parâmetro cidade_execucao. Por exemplo, use "--cidade_execucao=São Paulo" para testar somente São Paulo.

## Conferências

- Extração: quantidade de dias retornada pela API comparada com o período esperado e conferida novamente no JSON gravado na landing.
- Bronze: quantidade de linhas e somas de temperatura e precipitação comparadas com o arquivo de origem.
- Silver: quantidade de linhas e somas comparadas com os registros Bronze aprovados nas regras.
- Idempotência: o notebook Silver executa o mesmo MERGE duas vezes e consulta as métricas da operação no histórico Delta. O segundo MERGE precisa inserir, atualizar e remover zero linhas.
- Gold: as contagens de grupos, os eventos extremos e a precipitação acumulada são comparados com a Silver. Uma divergência interrompe a execução.

Os valores efetivos dessas conferências aparecem na saída dos notebooks durante a execução no workspace. O repositório não fixa números de exemplo como se fossem resultados de uma execução.

## Arquivos

- databricks.yml: configuração do bundle e target dev.
- resources/jobs.yml: definição do Job e das dependências.
- setup/00_setup_catalog.sql: criação do catálogo e do volume.
- src/notebooks/01_extracao.py: consulta a API e grava a landing.
- src/notebooks/02_bronze.py: transforma os JSONs e atualiza as tabelas Bronze.
- src/notebooks/03_analise_exploratoria.py: perfil exploratório da Bronze.
- src/notebooks/04_silver.py: regras de qualidade, MERGE e teste de idempotência.
- src/notebooks/05_gold.py: tabelas analíticas e conferências finais.
