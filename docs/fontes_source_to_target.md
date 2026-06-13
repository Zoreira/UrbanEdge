# Fontes e Source-to-Target Data Map

Este documento resume as fontes do UrbanEdge Lakehouse e o percurso dos dados
até às tabelas analíticas. A lógica seguida é simples: cada fonte entra primeiro
numa zona de preservação/auditoria, depois é normalizada em Silver e só depois é
agregada para consumo em Gold.

## Visão Geral das Fontes

| Fonte | Tipo | Frequência | Entrada | Primeira tabela do lakehouse | Utilização principal |
|---|---:|---:|---|---|---|
| OLTP/ERP PostgreSQL | Transacional | Bootstrap + CDC incremental | JDBC/Debezium/Kafka | `bronze.vendas_cdc`, `bronze.clientes_cdc`, `bronze.produtos_cdc`, `bronze.stock_cdc` | Vendas, clientes, produto e stock |
| Resale API simulada | Batch externo | Diária | JSON Lines em landing | `bronze.resale_prices` | Preços de mercado secundário |
| Social listening | Streaming externo | Contínua, micro-batch configurável | Kafka | `bronze.social_posts` | Buzz, sentimento e sinais de tendência |
| FX / taxas de câmbio | Referência externa | Diária | API/fallback determinístico | `bronze.taxas_cambio_raw` | Conversão de preços para EUR |

## OLTP/ERP

### Origem

O sistema operacional é simulado em PostgreSQL pelas tabelas `vendas`,
`clientes`, `produtos` e `stock`. No arranque inicial, o `seed_postgres.py`
gera o histórico. Após o bootstrap, o `gerador_oltp.py` continua a criar
eventos operacionais, capturados por Debezium.

### Mapa Source-to-Target

| Campo origem | Fonte | Transformação | Destino |
|---|---|---|---|
| `transaction_id` | `public.vendas` | Preservado como chave da venda | `bronze.vendas_cdc.transaction_id` → `silver.vendas_normalizadas.transaction_id` |
| `data_venda` | `public.vendas` | Conversão para data válida | `silver.vendas_normalizadas.sale_date` |
| `loja` | `public.vendas` | Normalização de nome/código de loja | `silver.vendas_normalizadas.store` |
| `produto_id` | `public.vendas` | Mapeamento para SKU canónico via `reference.mapa_ids_produto` | `silver.vendas_normalizadas.sku` |
| `sku` | `public.vendas` | Usado quando já está disponível | `silver.vendas_normalizadas.sku` |
| `cliente_id` | `public.vendas` | Preservado para dimensão cliente | `silver.vendas_normalizadas.customer_id` |
| `quantidade` | `public.vendas` | Validação de valores positivos | `silver.vendas_normalizadas.quantity` |
| `preco_unitario` | `public.vendas` | Validação numérica | `silver.vendas_normalizadas.unit_price` |
| `desconto_pct` | `public.vendas` | Validação de intervalo | `silver.vendas_normalizadas.discount_pct` |
| `total` | `public.vendas` | Rejeição se nulo ou negativo | `silver.vendas_normalizadas.total` |
| `__op`, `__deleted` | Debezium | Filtra deletes e controla inserts/updates | Silver normalizada |

Na Gold, as vendas são agregadas por dia, SKU e loja:

| Silver | Transformação | Gold |
|---|---|---|
| `silver.vendas_normalizadas` | `SUM(total)`, `SUM(quantity)`, contagem de transações | `gold.fact_vendas_diarias` |
| `silver.clientes_normalizados` | Dados ativos e email anonimizado | `gold.dim_cliente` |
| `silver.produtos_normalizados` | Catálogo ativo e enriquecido | `gold.dim_produto`, `gold.dim_marca` |
| `silver.stock_diario` | Agregação diária por SKU e loja | `gold.fact_stock_diario` |

## Resale

### Origem

A fonte de resale gera snapshots diários de preços por produto externo,
plataforma e tamanho. O ficheiro é depositado em landing como JSON Lines e
depois carregado para Bronze.

### Mapa Source-to-Target

| Campo origem | Transformação | Destino |
|---|---|---|
| `snapshot_id` | Chave técnica do snapshot | `bronze.resale_prices.snapshot_id` |
| `snapshot_ts` | Conversão para data | `silver.precos_revenda_diarios.price_date` |
| `plataforma` | Preservada | `silver.precos_revenda_diarios.plataforma` |
| `external_product_id` | Mapeamento para SKU canónico | `silver.precos_revenda_diarios.sku` |
| `marca`, `categoria`, `tamanho` | Preservados e normalizados | `silver.precos_revenda_diarios` |
| `currency` | Join com FX Silver | `silver.precos_revenda_diarios.currency` |
| `ask_price`, `bid_price`, `last_sale_price` | Média diária por SKU/tamanho/plataforma | `avg_ask`, `avg_bid`, `avg_last_sale` |
| `ask_price`, `bid_price`, `last_sale_price` + `silver.taxas_cambio.rate` | Conversão para EUR | `avg_ask_eur`, `avg_bid_eur`, `avg_last_sale_eur` |
| `premium_pct` | Média, máximo e mínimo | `avg_premium_pct`, `max_premium_pct`, `min_premium_pct` |
| `num_asks`, `num_bids`, `num_vendas_30d` | Indicadores de liquidez | `avg_num_asks`, `avg_num_bids`, `total_vendas_30d` |

Na Gold, estes sinais entram na análise de tendência de produto, cruzados com
vendas, stock e social.

## Social Listening

### Origem

A fonte social chega em streaming através de Kafka. Os posts são produzidos de
forma contínua e entram no lakehouse em micro-batches configuráveis. Na versão
actual, o intervalo operacional definido é de 5 minutos, mas pode ser alterado
através da variável `SOCIAL_STREAM_TRIGGER`.

Este desenho faz sentido porque a fonte é volátil e orientada a eventos. A
Bronze recebe os posts pouco tempo depois de serem publicados, preservando texto,
timestamp e métricas de engagement. A seguir, o mesmo micro-batch pode refrescar
Silver e Gold, permitindo que os dashboards de social/tendências sejam
actualizados com baixa latência sem processar cada mensagem isoladamente.

### Justificação do Streaming com Processamento Intradiário

Mesmo que a análise final mantenha grão diário por SKU, o processamento de 5 em
5 minutos é útil porque:

- os dados chegam em elevado volume e com estrutura semi-estruturada;
- a forma dos posts pode mudar mais facilmente do que uma tabela relacional;
- é útil preservar o evento original para reprocessamento e auditoria;
- a ingestão contínua evita perder eventos quando a produção é constante;
- a actualização intradiária permite detectar subidas de buzz ainda no próprio
  dia;
- o intervalo é configurável, permitindo trocar 5 minutos por 15 minutos, 1 hora
  ou outra cadência sem alterar o código.

Na prática:

```text
Kafka social contínuo
        ↓
Bronze em micro-batches de 5 min
        ↓
Silver social por SKU/data
        ↓
Gold social/tendências
```

### Mapa Source-to-Target

| Campo origem | Transformação | Destino |
|---|---|---|
| `post_id` | Chave do evento | `bronze.social_posts.post_id` |
| `plataforma` | Preservada | `bronze.social_posts.plataforma` |
| `timestamp` | Conversão para data | `silver.sentimento_social_diario.post_date` |
| `texto`, `nome_produto_mencionado` | Inferência de SKU por aliases/regras | `silver.sentimento_social_diario.sku` |
| `sku_ground_truth` | Usado para validação da inferência, não como dado de negócio | Auditoria/controlo |
| `likes`, `shares`, `comments`, `saves`, `views` | Agregação diária | `avg_engagement`, `total_views` |
| `user_followers`, `is_influencer` | Agregação de alcance | `influencer_posts`, `influencer_reach` |
| `is_verified`, `tem_link_produto` | Indicadores de qualidade/conversão | `verified_posts`, `posts_com_link` |
| `sentiment` ou API de sentimento | Normalização para classes e score | `avg_sentiment_score`, `sentiment_label`, percentagens por classe |

## FX / Taxas de Câmbio

### Origem

A fonte FX recebe taxas da `enrichment-api`. Se a API estiver indisponível, o
job usa um fallback determinístico local para manter a execução reprodutível.

É incluída a taxa `EUR -> EUR = 1.0` porque simplifica os joins: todos os preços
podem passar pela mesma regra de conversão, incluindo os que já vêm em EUR.
Assim evita-se lógica especial do tipo "se for EUR não faz join". O resultado é
mais simples de manter e auditar.

### Mapa Source-to-Target

| Campo origem | Transformação | Destino |
|---|---|---|
| `rate_date` | Conversão para data | `bronze.taxas_cambio_raw.rate_date` → `silver.taxas_cambio.rate_date` |
| `base_currency` | Normalização para maiúsculas | `silver.taxas_cambio.base_currency` |
| `quote_currency` | Normalização para maiúsculas | `silver.taxas_cambio.quote_currency` |
| `rate` | Validação `rate > 0` | `silver.taxas_cambio.rate` |
| `provider` | Preservado para auditoria | `bronze.taxas_cambio_raw.provider`, `silver.taxas_cambio.provider` |
| `ingested_at` | Timestamp de ingestão | Bronze e Silver |

Depois, a tabela `silver.taxas_cambio` é usada pela Silver Resale:

| Entrada | Transformação | Saída |
|---|---|---|
| `resale.currency`, `resale.price_date` | Join com `silver.taxas_cambio` por moeda e data | `fx_rate_to_eur` |
| `ask_price`, `bid_price`, `last_sale_price` | Multiplicação pela taxa | preços equivalentes em EUR |

## Resumo do Fluxo Completo

```text
Fontes
  OLTP/ERP, Resale, Social, FX

Bronze
  Preserva eventos, snapshots e leituras de fonte

Silver
  Normaliza, valida, deduplica e enriquece

Reference
  Resolve IDs externos para SKU canónico

Gold
  Agrega para análise: vendas, tendências, stock, social e previsões

Audit/Quality
  Regista portões, profiling, rejeições e métricas de execução/modelos
```
