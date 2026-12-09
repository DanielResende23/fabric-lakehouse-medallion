# Lakehouse Medallion no Microsoft Fabric: perdas no e-commerce

[![ci](https://github.com/DanielResende23/fabric-lakehouse-medallion/actions/workflows/ci.yml/badge.svg)](https://github.com/DanielResende23/fabric-lakehouse-medallion/actions/workflows/ci.yml)

🇧🇷 Português · [🇺🇸 English](README.en.md)

Projeto de ponta a ponta no **Microsoft Fabric**: ingestão de dados públicos de e-commerce em **Bronze**, limpeza e qualidade em **Silver**, **star schema** em **Gold** com notebooks PySpark, e um **modelo semântico Direct Lake** versionado em **PBIP/TMDL**, preparado para o **Copilot**. Tudo versionado no Git: o workspace DEV sincroniza pela **Git integration** do Fabric, e o notebook `scripts/nb_fw_deploy_from_github.ipynb` publica a pasta `/fabric` num workspace pela API REST. Um **deployment pipeline** DEV → TST → PRD está planejado, ainda não criado.

A pergunta de negócio: quanto um marketplace perde com pedidos cancelados, itens indisponíveis e entregas atrasadas.

Projeto irmão: [databricks-delta-unity-catalog](https://github.com/DanielResende23/databricks-delta-unity-catalog), a mesma arquitetura medallion em outra plataforma (Databricks, Delta Lake, Unity Catalog, Lakeflow) e com outro dataset (corridas de táxi de Nova York).

---

## Problema de negócio

O [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) é um marketplace brasileiro que conecta lojistas a grandes canais de venda. O dataset público tem **~100 mil pedidos (set/2016 a out/2018)** com itens, pagamentos, entregas e avaliações reais (anonimizadas).

No varejo on-line a perda não aparece só como estoque: aparece como **venda que não se concretiza** e como **cliente que não volta**. O projeto responde:

1. **Quanto da receita se perde** em pedidos cancelados ou indisponíveis, e em quais categorias?
2. **Qual o nível de serviço de entrega**: quantos pedidos chegam depois da data prometida, onde e com quais vendedores?
3. **O atraso derruba a satisfação?** Nota média de avaliação no prazo x atrasado.
4. **Quanto pesa o frete** sobre o valor do produto, por região?

| KPI | Medida | Regra |
|---|---|---|
| Receita perdida | `Receita Perdida`, `% Receita Perdida` | Produto + frete de pedidos *Cancelado* ou *Indisponível* |
| Nível de serviço | `% Pedidos Atrasados`, `Atraso Médio (dias)` | Entregue depois da data prevista; base = pedidos entregues |
| Satisfação | `Nota Média de Avaliação`, `% Avaliações Negativas` | Nota 1 a 5; negativa = 1 ou 2 |
| Custo logístico | `% Frete sobre Produtos` | Frete / valor dos produtos |

## Arquitetura

```mermaid
flowchart LR
    subgraph src[Origem]
        csv[9 CSVs Olist<br/>Kaggle, CC BY-NC-SA]
    end
    subgraph fabric[Microsoft Fabric · workspace por ambiente]
        direction LR
        pl{{pl_daily_load_olist<br/>Data Pipeline}}
        subgraph bronze[lh_bronze]
            files["Files/landing/olist"]
            b[(olist.*<br/>texto bruto<br/>snapshot por lote)]
        end
        subgraph silver[lh_silver]
            s[(commercial.*<br/>tipado, limpo, MERGE)]
            fw[(framework.etl_run_log<br/>framework.dq_result)]
            q[(quarantine.*)]
        end
        subgraph gold[lh_gold]
            g[(commercial.dim_* / fact_*<br/>shared.dim_date<br/>V-Order)]
        end
        sm[[Olist Vendas e Perdas<br/>modelo Direct Lake on OneLake]]
        rpt[Relatório PBIR]
        cop[Copilot / Data Agent]
    end
    csv -->|upload ou API Kaggle<br/>segredo no Key Vault| files
    files -->|nb_bronze_ingest_olist| b
    b -->|nb_silver_load_commercial<br/>regras de DQ| s
    b -.->|reprovados| q
    s -->|nb_gold_build_star_schema<br/>testes de integridade| g
    g -->|framing<br/>nb_gold_refresh_semantic_model| sm
    sm --> rpt
    sm --> cop
    pl -.->|orquestra| b & s & g & sm
```

| Camada | Item | Conteúdo | Padrão de carga |
|---|---|---|---|
| Bronze | `lh_bronze.olist` | 9 tabelas, colunas como texto, metadados `dp_` | Append por lote, partição por data de ingestão, `replaceWhere` idempotente |
| Silver | `lh_silver.commercial` | 8 entidades limpas e tipadas (`sales_order`, `customer`, ...) | `MERGE` por chave natural com `dp_row_hash` |
| Gold | `lh_gold.commercial`, `lh_gold.shared` | 6 dimensões e 3 fatos | Overwrite após testes de integridade e reconciliação |
| Semântica | `Olist Vendas e Perdas` | Direct Lake on OneLake, 39 medidas DAX | Framing no fim do pipeline |

## Modelo dimensional (Gold)

```mermaid
erDiagram
    dim_date ||--o{ fact_sales : purchase_date_key
    dim_date ||--o{ fact_order : "purchase_date_key (+ delivered, inativo)"
    dim_date ||--o{ fact_payment : purchase_date_key
    dim_customer ||--o{ fact_sales : customer_key
    dim_customer ||--o{ fact_order : customer_key
    dim_customer ||--o{ fact_payment : customer_key
    dim_order_status ||--o{ fact_sales : order_status_key
    dim_order_status ||--o{ fact_order : order_status_key
    dim_order_status ||--o{ fact_payment : order_status_key
    dim_seller ||--o{ fact_sales : seller_key
    dim_product ||--o{ fact_sales : product_key
    dim_payment_type ||--o{ fact_payment : payment_type_key

    fact_sales {
        string order_id
        int order_item_number
        decimal item_price_amount
        decimal freight_amount
        decimal gross_amount
        boolean is_late
        boolean is_lost
    }
    fact_order {
        string order_id
        int item_count
        decimal order_amount
        int delivery_days
        int delay_days
        boolean is_late
        boolean is_lost
        int review_score
    }
    fact_payment {
        string order_id
        int payment_sequential
        int installment_count
        decimal payment_amount
    }
```

| Tabela no modelo | Gold | Grão |
|---|---|---|
| Vendas | `commercial.fact_sales` | Item de pedido |
| Pedidos | `commercial.fact_order` | Pedido (snapshot acumulado do ciclo) |
| Pagamentos | `commercial.fact_payment` | Pagamento do pedido |
| Calendário | `shared.dim_date` | Dia |
| Cliente, Vendedor, Produto, Status do Pedido, Forma de Pagamento | `commercial.dim_*` | 1 linha por membro + desconhecido (`-1`) |

## Decisões de modelagem

Registradas como ADRs em [`docs/decisions`](docs/decisions):

- [**0001**](docs/decisions/0001-lakehouse-por-camada.md) Um lakehouse por camada, com schemas por sistema/domínio; notebooks sem lakehouse padrão, com caminhos OneLake resolvidos no workspace em execução (o mesmo código roda em DEV, TST e PRD).
- [**0002**](docs/decisions/0002-modelagem-gold.md) Três fatos em grãos diferentes (item, pedido, pagamento) com dimensões conformadas; chaves `BIGINT` por `xxhash64`; membro `-1`; status agrupado em *Concluído / Em andamento / Perdido* na Gold, para a regra de perda existir em um lugar só.
- [**0003**](docs/decisions/0003-cargas-e-idempotencia.md) Cargas idempotentes e rastreáveis: o `RunId` do pipeline vira `dp_batch_id` em todas as camadas, no run log e no resultado de DQ.
- [**0004**](docs/decisions/0004-direct-lake-on-onelake.md) Direct Lake on OneLake (sem fallback silencioso para DirectQuery), V-Order e manutenção Delta; rebind automático do modelo por ambiente via Semantic Link.

## Modelo semântico AI-ready

[`fabric/Olist Vendas e Perdas.SemanticModel`](fabric/Olist%20Vendas%20e%20Perdas.SemanticModel/definition) em TMDL:

- Nomes de negócio em pt-BR, tradução **en-US** (`cultures/en-US.tmdl`) para tabelas e medidas.
- **Descrição em toda tabela, coluna visível e medida**, com grão, unidade e exclusões.
- Chaves ocultas com nome técnico, `summarizeBy: none` em códigos e anos, `sortByColumn` em meses e dias, `dataCategory` em cidade, UF, CEP e coordenadas.
- Calendário marcado como tabela de datas, sem Auto date/time, `discourageImplicitMeasures` ligado.
- Medidas em display folders (`01 Base`, `02 Tempo`, `04 Percentuais`), variantes AA, MA, Δ% e YTD dos KPIs principais, `DIVIDE`, `KEEPFILTERS` e `USERELATIONSHIP` explícitos.
- Kit do Copilot em [`docs/copilot`](docs/copilot): AI instructions com glossário, verified answers e [15 perguntas de teste](docs/copilot/test-questions.md).
- O TMDL do Git traz **GUIDs zerados** (placeholder) na expressão `OneLake_Gold`: são IDs de exemplo, não de um workspace real. O modelo só lê dados depois que o último passo do pipeline (`nb_gold_refresh_semantic_model`) o reaponta para o `lh_gold` do workspace em que está.

## Qualidade de dados

Regras declaradas no código (`DqRule`), resultado em `lh_silver.framework.dq_result`, linhas reprovadas em `lh_silver.quarantine.*`, e a Gold só é publicada se fechar com a Silver. Detalhes, regras e problemas conhecidos do dataset em [`docs/data-quality.md`](docs/data-quality.md).

## CI/CD

Workspace DEV conectado a este repositório (pasta `/fabric`) pela **Git integration**. Como alternativa, `scripts/nb_fw_deploy_from_github.ipynb` publica os itens da pasta `/fabric` num workspace pela API REST do Fabric. O deployment pipeline DEV → TST → PRD ainda não foi criado: o desenho planejado (sem regras de deployment, graças ao rebind por notebook) e o checklist de promoção estão em [`docs/cicd.md`](docs/cicd.md).

**CI de qualidade** ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)), sem capacidade Fabric, em push na `main` e em pull requests:

- JSON válido em todos os itens (PBIR, `.platform`, pipeline, notebooks); TMDL com verificação estrutural (indentação, declarações, nomes únicos, `sortByColumn`, relacionamentos e referências `Tabela[Campo]` do DAX); todo campo usado pelo relatório existe no modelo ([`ci/check_fabric_items.py`](ci/check_fabric_items.py)). Não há parser oficial de TMDL fora do .NET, então a verificação é um script próprio.
- `ruff` nos notebooks PySpark, tratando o `%run nb_fw_utils` ([`ci/lint_notebooks.py`](ci/lint_notebooks.py)).
- `pytest` ([`tests/`](tests)): as regras `DqRule` são lidas do próprio notebook Silver e avaliadas (DuckDB) numa amostra mínima no formato do Olist, e a reconciliação Gold x Silver é reproduzida em pandas. Os testes cobrem a lógica das regras, não a execução no Fabric.

## Estrutura do repositório

```
fabric/                                   # pasta conectada à Git integration do Fabric
├── lh_bronze.Lakehouse/ lh_silver.Lakehouse/ lh_gold.Lakehouse/
├── nb_fw_utils.Notebook/                 # caminhos OneLake, escrita Delta, MERGE, run log, DQ
├── nb_bronze_ingest_olist.Notebook/
├── nb_silver_load_commercial.Notebook/
├── nb_gold_build_star_schema.Notebook/
├── nb_gold_refresh_semantic_model.Notebook/
├── nb_fw_maintain_tables.Notebook/       # OPTIMIZE VORDER -> framing -> VACUUM
├── pl_daily_load_olist.DataPipeline/
├── Olist Vendas e Perdas.SemanticModel/  # TMDL, Direct Lake on OneLake
├── Olist Vendas e Perdas.Report/         # PBIR, thin report
└── Olist Vendas e Perdas.pbip
scripts/
└── nb_fw_deploy_from_github.ipynb        # publica a pasta /fabric num workspace pela API REST
ci/                                       # validação estática dos itens do Fabric e lint dos notebooks
tests/                                    # pytest: regras de DQ e reconciliação Gold
docs/
├── decisions/  copilot/  img/
├── cicd.md
└── data-quality.md
```

### `scripts/`

[`scripts/nb_fw_deploy_from_github.ipynb`](scripts/nb_fw_deploy_from_github.ipynb) é um notebook do Fabric que publica os itens da pasta `/fabric` num workspace pela API REST do Fabric, como alternativa à Git integration (tenants sem sincronização com o GitHub). É idempotente (cria o que falta e atualiza a definição do que já existe) e roda em duas etapas: `stage = "base"` (lakehouses com schemas, notebooks e pipeline) e `stage = "model"` (modelo semântico Direct Lake e relatório), trocando os GUIDs zerados do TMDL pelo workspace e pelo `lh_gold` de destino.


## Screenshots

Primeira execução completa em uma capacidade Fabric trial (workspace conectado a este repositório pela Git integration).

**Relatório "Perdas no E-commerce"** sobre o modelo Direct Lake: R$ 15,8 mi de receita bruta, 0,7% perdidos em cancelamentos e indisponibilidade, 6,8% dos pedidos entregues com atraso, e a nota média cai de ~4,3 (no prazo) para ~2,3 (atrasado).

![Relatório](docs/img/05-report.jpg)

**`pl_daily_load_olist`**: Bronze, Silver, Gold e rebind + framing do modelo. A primeira tentativa da Gold caiu por limite de sessões Spark simultâneas da capacidade trial (HTTP 430) e o retry da atividade resolveu.

![Execução do pipeline](docs/img/02-pipeline-run.jpg)

**Linhagem do workspace**: `lh_gold` → modelo Direct Lake → relatório, com o workspace sincronizado com a branch `main`.

![Linhagem do workspace](docs/img/01-workspace-lineage.jpg)

**`lh_gold` com schemas** `commercial` (dimensões e fatos) e `shared` (`dim_date`), gravados pelos notebooks por caminho OneLake.

![Schemas do lh_gold](docs/img/03-lakehouse-schemas.jpg)

**Modelo semântico** em star schema: três fatos (Vendas, Pedidos, Pagamentos) e dimensões conformadas, com chaves técnicas ocultas.

![Modelo semântico](docs/img/04-semantic-model.jpg)

## Stack

Microsoft Fabric (Lakehouse, Data Pipeline, Notebooks PySpark/Delta Lake, Direct Lake, Git integration, API REST do Fabric) · Power BI (PBIP, TMDL, PBIR, DAX) · Semantic Link · Copilot · GitHub Actions (ruff, pytest, DuckDB).

## Licença e dados

Código sob [MIT](LICENSE). Os dados **não** estão neste repositório: o *Brazilian E-Commerce Public Dataset by Olist* é distribuído no Kaggle sob [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), com atribuição à Olist.

---

**Daniel Resende** · Analytics Engineer · [Portfólio](https://danielresende23.github.io/Portfolio) · [LinkedIn](https://www.linkedin.com/in/daniel-resend/)
