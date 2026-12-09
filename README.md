# Selic-taxas

Pipeline medalhão de taxas de juros Selic e comparativo com taxas europeias.

## Databricks Asset Bundles

O bundle define o alvo `dev` e o job `pipeline_selic_brasil_europa`. O job
executa as seis ingestões Bronze em paralelo, espera todas terminarem antes de
processar a Silver e, por fim, atualiza as tabelas Gold. Ele é manual e usa
compute serverless `STANDARD`; nenhuma execução é agendada automaticamente.

### Pré-requisitos

- Databricks CLI instalado e autenticado para o workspace de destino.
- Permissões para criar e gravar no catálogo Unity Catalog `selic`, incluindo
  schemas e volumes Bronze.
- Acesso de rede do workspace às APIs públicas usadas na ingestão.

Autentique-se no workspace, caso ainda não tenha um perfil configurado:

```bash
databricks auth login --host https://<workspace-url> --profile selic-taxas
```

Valide, publique e execute o bundle:

```bash
databricks bundle validate --strict --target dev --profile selic-taxas
databricks bundle deploy --target dev --profile selic-taxas
databricks bundle run pipeline_selic_brasil_europa --target dev --profile selic-taxas
```

O job aceita os parâmetros `ano` (padrão `2025`) e `extrair` (padrão `sim`).
Para sobrescrevê-los em uma execução:

```bash
databricks bundle run pipeline_selic_brasil_europa --target dev --profile selic-taxas \
  --params ano=2024,extrair=sim
```

Use `extrair=nao` somente quando a landing daquele ano já estiver completa.

Os notebooks usam o catálogo fixo `selic`. Portanto, o alvo `dev` deve ser
implantado em um workspace de desenvolvimento; não há alvo `prod` até que o
catálogo possa ser configurado por ambiente e os dados fiquem isolados.
