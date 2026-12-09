# Selic-taxas

Lakehouse medalhão no Databricks para analisar taxas de juros, inflação,
câmbio e uma proxy de risco de crédito do Brasil e da área do euro.

Repositório: [cabralparisotto/Selic-taxas](https://github.com/cabralparisotto/Selic-taxas)

## Perguntas de negócio

1. **Como evoluem mensalmente juros, inflação, câmbio e risco no Brasil em
   comparação com a área do euro?**
2. **Qual foi o resumo anual dos juros reais, do diferencial Brasil–Europa,
   do câmbio e da proxy de risco?**

As taxas são apresentadas lado a lado, não somadas entre fontes ou países.
Uma taxa nominal, inflação e câmbio têm unidades e frequências diferentes;
por isso, as transformações para juros reais e anualizações são explícitas na
Gold. O indicador World Bank empregado é uma proxy de risco de crédito sobre
empréstimos, não um spread soberano puro.

## Fontes e APIs

As APIs abaixo são públicas e o código atual não usa chave de API nem token.
Cada fonte é selecionada pelo widget `fonte` do notebook Bronze.

| Código da fonte | Série/indicador | API consultada | Unidade/frequência de origem |
|---|---|---|---|
| `selic_bcb` | BCB/SGS série 11 — Selic nominal | [API BCB](https://api.bcb.gov.br/dados/serie/bcdata.sgs.11/dados) | Percentual diário, dias úteis |
| `ipca_bcb` | BCB/SGS série 433 — IPCA | [API BCB](https://api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados) | Percentual mensal |
| `juros_euro_ecb` | ECB Deposit Facility Rate | [ECB Data API](https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR.DFR.LEV) | Percentual ao ano; observações diárias |
| `inflacao_euro_eurostat` | HICP, variação anual da área do euro `EA20` | [Eurostat API](https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_manr) | Percentual em 12 meses; mensal |
| `cambio_eur_brl_ecb` | Taxa de referência EUR/BRL do ECB | [ECB Data API](https://data-api.ecb.europa.eu/service/data/EXR/D.BRL.EUR.SP00.A) | BRL por EUR; diária |
| `risco_brasil_alemanha_worldbank` | World Bank/IMF `FR.INR.RISK` para `BRA` e `DEU` | [World Bank API](https://api.worldbank.org/v2/country/BRA%3BDEU/indicator/FR.INR.RISK) | Percentual; anual |

As chamadas mensais usam janelas de início e fim do mês. O BCB recebe
`formato=json`, `dataInicial` e `dataFinal`; o ECB recebe `startPeriod`,
`endPeriod` e `format=jsondata`; o Eurostat recebe os filtros `geo=EA20`,
`coicop=CP00` e `unit=RCH_A`. A consulta World Bank usa o ano selecionado e
`per_page=100`.

## Arquitetura e tabelas

O catálogo Unity Catalog do projeto é `selic`. Os notebooks criam os schemas
`bronze`, `silver` e `gold`, além dos volumes `selic.bronze.landing` e
`selic.bronze.checkpoints`.

```text
API pública
  └── Bronze notebook: API → arquivos originais → tabelas Bronze
        └── Silver notebook: parse → contrato → qualidade/quarentena → MERGE
              └── Gold notebook: métricas mensais e resumo anual
```

### Bronze — ingestão e preservação

O notebook [`bronze_ingestao.py`](./bronze_ingestao.py) é compartilhado por
todas as fontes. `fonte`, `ano` e `extrair` são widgets; caminhos de landing,
checkpoint, schema do Auto Loader e nome de tabela são derivados desses
parâmetros. O operador escolhe a fonte, não digita o nome da tabela nem o
caminho de saída.

| Item | Convenção |
|---|---|
| Landing mensal | `/Volumes/selic/bronze/landing/<fonte>/ano=<ano>/mes=<MM>.json` |
| Landing World Bank | `/Volumes/selic/bronze/landing/<fonte>/ano=<ano>/periodo=ano.json` |
| Checkpoint Auto Loader | `/Volumes/selic/bronze/checkpoints/<fonte>/` |
| Schema Auto Loader | `/Volumes/selic/bronze/checkpoints/<fonte>/_schema` |
| Tabela raw | `selic.bronze.<fonte>_raw` |

O corpo original da resposta é gravado na landing antes da leitura por Auto
Loader. As respostas BCB, ECB e Eurostat são mantidas como JSON; o envelope
World Bank é mantido como texto bruto para não forçar um schema incompatível
sobre metadados e registros.

Antes de gravar, cada resposta passa por validação estrutural específica:

- BCB: lista de registros, data dentro da janela, valor numérico não vazio e
  sem datas repetidas na resposta;
- ECB: objeto JSON com `dataSets` e `structure`;
- Eurostat: objeto JSON com `value`, `id` e `size`;
- World Bank: envelope com metadados e lista de registros contendo país, ano
  e valor.

Ao final, o notebook verifica a quantidade de **arquivos** na landing:
12 arquivos mensais para cada fonte mensal ou um arquivo anual para o World
Bank. Isso verifica a presença das janelas esperadas, mas **não** compara a
quantidade de observações a um total informado pela API. As contagens de
registros são exibidas durante a carga Bronze; não há um total de registros
esperado fixo para essas APIs.

`extrair=sim` consulta e atualiza os arquivos do ano. `extrair=nao` não chama
as APIs e só deve ser usado quando os arquivos daquele ano já estiverem
completos. O Auto Loader usa `availableNow=True` e checkpoint por fonte.

### Silver — contrato, grão e versão

O notebook [`03_silver.py`](./03_silver.py) normaliza as seis tabelas Bronze
para `selic.silver.indicadores`. O parâmetro `fonte` aceita uma fonte ou
`todas` (padrão do Job).

**Grão:** uma observação de um indicador, em uma região, numa data de
referência.

**Chave natural:** `(fonte, indicador, regiao, data_referencia)`.

| Coluna | Tipo | Significado |
|---|---|---|
| `fonte` | `STRING NOT NULL` | Código da API/série de origem |
| `indicador` | `STRING NOT NULL` | Nome canônico da medida |
| `regiao` | `STRING NOT NULL` | `BR`, `EA20`, `BRA` ou `DEU`, conforme a série |
| `data_referencia` | `DATE NOT NULL` | Data ou início do período da observação |
| `valor` | `DOUBLE` | Valor convertido para número, preservando a unidade descrita |
| `unidade` | `STRING` | Unidade original/canônica, por exemplo percentual ao dia ou BRL por EUR |
| `frequencia` | `STRING` | Frequência da observação |
| `moeda` | `STRING` | Moeda ou convenção associada à série |
| `origem` | `STRING` | Nome legível da série e da instituição |
| `atualizado_em` | `TIMESTAMP` | Timestamp de ingestão da linha Bronze |
| `hash_registro` | `STRING` | SHA-256 dos campos econômicos normalizados |
| `_source_file` | `STRING` | Arquivo de origem na landing |
| `_ingested_at` | `TIMESTAMP` | Timestamp da carga Bronze |

A Silver declara schema explícito e uma chave primária informativa no Unity
Catalog. A unicidade operacional é protegida pela deduplicação da origem e
pelo `MERGE`; a declaração da chave, por si só, não é tratada como mecanismo
de deduplicação. O Change Data Feed é habilitado na tabela.

O hash é calculado após a normalização com fonte, indicador, região, data,
valor, unidade, frequência e moeda. Antes do `MERGE`, linhas repetidas pela
chave são reduzidas a uma: prioriza-se `_ingested_at`, depois
`atualizado_em` e, por fim, o hash. O `MERGE` atualiza uma linha existente
somente se o hash mudou e insere chaves novas. Assim, reler conteúdo idêntico
deve produzir zero atualizações no segundo processamento; essa expectativa
deve ser confirmada no histórico Delta (`numTargetRowsUpdated`) após duas
execuções reais da mesma carga.

#### Qualidade e escopo

O notebook imprime o total normalizado, o total em quarentena e a contagem por
motivo. O escopo escolhido é: registros que falham as regras abaixo são
gravados em `selic.silver.indicadores_quarentena` e não entram na tabela
canônica; registros válidos seguem para deduplicação e `MERGE`.

| Regra medida | Violação | Tratamento |
|---|---|---|
| Chave sem nulos | Nulo em `fonte`, `indicador`, `regiao` ou `data_referencia` | Quarentena |
| Data não futura | `data_referencia > current_date()` | Quarentena |
| Valor numérico amplo | `valor` nulo, não finito ou fora de `-1000 < valor < 1000` | Quarentena |
| Unicidade da chave | Mais de uma observação com a mesma chave na carga | Reduzida pela janela de versão antes do `MERGE`; o notebook também consulta duplicatas na Silver após a carga |

A faixa de valor é deliberadamente ampla e comum às fontes: evita rejeitar
valores negativos apenas por sinal. O código não presume que um valor negativo
seja inválido. Duplicatas de origem não vão para quarentena; atualmente não é
impresso um total descartado pela deduplicação, embora a tabela final seja
consultada para localizar chaves duplicadas.

**Decisões de escopo:** manter unidade e frequência explícitas; preservar
observações históricas válidas; não transformar ausência em zero; não misturar
regiões/fontes/indicadores; não calcular juros reais ou converter juros por
câmbio na Silver. O número efetivo de linhas depende das respostas e do ano
processado, por isso o notebook mostra as contagens da execução em vez de
registrar aqui números fixos.

### Gold — perguntas, grãos e conferência

O notebook [`04_gold.py`](./04_gold.py) cria duas tabelas analíticas com
`CREATE OR REPLACE TABLE` e comentário de tabela:

| Tabela | Pergunta/grão | Conteúdo principal |
|---|---|---|
| `selic.gold.perfil_mensal_brasil_europa` | Como está o perfil em cada mês? Uma linha por mês de calendário. | Selic e IPCA do Brasil; ECB DFR e HICP da área do euro; câmbio EUR/BRL; juros reais; diferenciais de juros e do proxy de risco. |
| `selic.gold.resumo_anual_brasil_europa` | Como resumir o perfil e os diferenciais por ano? Uma linha por ano. | Médias anuais das métricas mensais, meses com dados, primeira/última competência, níveis de risco e variação anual EUR/BRL. |

Regras de cálculo relevantes:

- A Selic diária média é anualizada por capitalização com 252 dias úteis por
  padrão (widget permite 252 ou 360).
- O IPCA mensal é anualizado por capitalização de 12 meses.
- Juros reais são aproximados pela fórmula de Fisher:
  `((1 + taxa_nominal) / (1 + inflação) - 1) × 100`.
- ECB DFR e HICP já são apresentados em base anual; a comparação real é feita
  apenas quando ambas as medidas estão disponíveis.
- EUR/BRL é mostrado como nível médio e como variação entre períodos. Não se
  converte diretamente um percentual de juros usando a taxa de câmbio.
- O risco Brasil menos Alemanha é o diferencial de `FR.INR.RISK`, apresentado
  como proxy de risco de crédito sobre empréstimos, não como spread soberano.

A conferência exibida no notebook agrupa por mês, fonte e indicador e compara
contagem e soma dos valores da Silver com a base mensal usada na transformação.
O status é `OK` se as contagens coincidem e a diferença absoluta da soma é
menor que `0.0000001`; caso contrário, mostra `DIVERGENTE`. Essa conferência
não cria uma terceira tabela de negócio. No código atual, o resultado é
exibido, mas uma divergência não faz o notebook falhar automaticamente.

## Databricks Asset Bundle e Job

A configuração está em [`databricks.yml`](./databricks.yml). O bundle se chama
`lakehouse-selic`, tem alvo padrão `dev` e define o Job
`pipeline_selic_brasil_europa`.

O DAG é:

```text
seis tarefas Bronze em paralelo
               ↓ (todas concluídas)
silver_indicadores (fonte=todas)
               ↓
gold_perfil_brasil_europa
```

Parâmetros do Job:

| Parâmetro | Padrão | Aplicação |
|---|---|---|
| `ano` | `2025` | Passado às seis tarefas Bronze |
| `extrair` | `sim` | Decide se cada tarefa Bronze chama a API |

Cada tarefa Bronze também recebe `fonte` como parâmetro de tarefa. A Silver
recebe `fonte=todas`. A tarefa Gold não recebe parâmetros do Job no YAML atual;
usa os widgets do notebook: `data_inicio=2000-01-01`,
`data_fim=2099-12-31` e `dias_uteis_ano=252`. Portanto, o ano passado ao Job
controla a ingestão Bronze, mas não restringe automaticamente o escopo da Gold.

O Job limita execuções simultâneas a uma, usa `STANDARD`, não tem agenda e não
declara cluster. O destino `dev` usa modo development e compute serverless
implícito para as tarefas notebook. O catálogo está fixo como `selic`; não há
alvo `prod` até haver isolamento de catálogo/ambiente e validação das
permissões correspondentes.

### Pré-requisitos e execução

- Databricks CLI instalado e autenticado para o workspace.
- Permissão para criar o catálogo `selic`, schemas, volumes e tabelas no
  Unity Catalog.
- Acesso de rede do workspace aos endpoints públicos listados acima.

Configure um perfil (substitua a URL pelo host do workspace):

```bash
databricks auth login --host https://<workspace-url> --profile selic-taxas
```

Valide, faça deploy e execute:

```bash
databricks bundle validate --strict --target dev --profile selic-taxas
databricks bundle deploy --target dev --profile selic-taxas
databricks bundle run pipeline_selic_brasil_europa --target dev --profile selic-taxas
```

Exemplo de execução para outro ano:

```bash
databricks bundle run pipeline_selic_brasil_europa --target dev --profile selic-taxas \
  --params ano=2024,extrair=sim
```

Depois que a landing daquele ano estiver completa, `extrair=nao` permite
reprocessar as camadas a partir dos arquivos existentes.

## Reprodutibilidade e segurança

- As APIs integradas são públicas; o código atual não exige nem armazena
  chaves de API.
- Não grave tokens, senhas, arquivos `.databrickscfg` ou valores secretos no
  repositório. O [`.gitignore`](./.gitignore) exclui estado local do bundle,
  credenciais locais, ambientes virtuais, caches e arquivos `.env`; `.env.example`
  pode ser versionado sem segredos.
- A landing preserva os corpos originais para permitir auditoria e reconstrução
  da Bronze sem nova chamada à API.
- Os checkpoints do Auto Loader são por fonte e não devem ser apagados para
  forçar reprocessamento sem avaliar as consequências.
- A Silver mantém histórico Delta/Change Data Feed; a Gold é recalculada a
  partir da Silver em cada execução.

## Estado da validação

O bundle foi validado com `databricks bundle validate --strict --target dev`.
Essa validação confirma a configuração, não cria os recursos nem prova que a
execução das APIs, do Job ou dos notebooks terminou com sucesso. Deploy e
execução completa precisam ser feitos no workspace de destino; após duas
execuções idênticas, confira no histórico da Silver que o segundo `MERGE`
atualizou zero linhas.

Limitações conhecidas do código atual:

1. A Silver tem schema explícito e documentação de colunas neste README, mas
   o `CREATE TABLE` ainda não declara `COMMENT` individual em cada coluna.
2. A landing valida a quantidade de arquivos esperada por período, não um total
   de observações informado pela API.
3. A contagem das violações de chave nula, data futura e valor inválido é
   exibida; a quantidade de duplicatas removidas antes do `MERGE` não é
   apresentada separadamente.
4. A auditoria Gold compara a Silver com a base agregada usada na transformação
   e é exibida; não há falha automática do Job quando o status é divergente.
5. Não há registro de deploy e de execução completa bem-sucedida neste
   repositório. Uma validação bem-sucedida do bundle não substitui esse teste.
