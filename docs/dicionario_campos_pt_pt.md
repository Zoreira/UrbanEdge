# Dicionário de Campos em Português

Este documento normaliza os nomes de apresentação dos campos do UrbanEdge em pt-PT. Os nomes técnicos podem continuar iguais nas tabelas físicas, sobretudo na Bronze, porque representam a forma como os dados chegam das fontes. Para relatórios, dashboards, documentação e apresentação do projecto, devem ser usados os nomes de negócio abaixo.

## Critério de Nomenclatura

- A Bronze preserva a origem dos dados e pode manter nomes técnicos, campos CDC e nomes de APIs externas.
- A Silver aplica limpeza, normalização, deduplicação e enriquecimento.
- A Gold é a camada analítica e deve ser apresentada com nomes de negócio em português.
- Campos técnicos como `__op`, `__ts_ms`, `ingested_at` e `processed_at` devem aparecer apenas em auditoria, exploração técnica ou explicação do pipeline.

## Campos Técnicos Transversais

| Campo técnico | Nome de negócio em pt-PT | Significado |
|---|---|---|
| `__op` | operacao_cdc | Tipo de operação capturada pelo Debezium: criação, actualização, leitura inicial ou eliminação. |
| `__ts_ms` | timestamp_cdc_ms | Instante técnico do evento CDC em milissegundos. |
| `__deleted` | eliminado_cdc | Indica se o registo foi eliminado na origem. |
| `ingested_at` | ingerido_em | Momento em que o registo entrou no lago. |
| `processed_at` | processado_em | Momento em que o registo foi transformado para a camada seguinte. |
| `fonte` | fonte_dados | Sistema ou processo de origem do registo. |

## Fonte OLTP: Vendas

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `transaction_id` | identificador_transaccao |
| `data_venda` | data_venda |
| `sale_date` | data_venda |
| `loja` | loja |
| `store` | loja |
| `produto_id` | identificador_produto_origem |
| `source_product_id` | identificador_produto_origem |
| `sku` | sku |
| `cliente_id` | identificador_cliente |
| `customer_id` | identificador_cliente |
| `quantidade` | quantidade |
| `quantity` | quantidade |
| `preco_unitario` | preco_unitario |
| `unit_price` | preco_unitario |
| `desconto_pct` | percentagem_desconto |
| `discount_pct` | percentagem_desconto |
| `total` | valor_total |
| `revenue` | receita |
| `metodo_pag` | metodo_pagamento |
| `payment_method` | metodo_pagamento |
| `canal` | canal_venda |
| `channel` | canal_venda |
| `criado_em` | criado_em |
| `units_sold` | unidades_vendidas |
| `n_transactions` | numero_transaccoes |
| `avg_discount` | desconto_medio |
| `avg_unit_price` | preco_unitario_medio |
| `margem_bruta_estimada` | margem_bruta_estimada |
| `ticket_medio` | ticket_medio |

## Fonte OLTP: Clientes

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `cliente_id` | identificador_cliente |
| `nome` | nome_cliente |
| `email` | email_cliente |
| `email_hash` | hash_email_cliente |
| `segmento` | segmento_cliente |
| `cidade` | cidade_cliente |
| `criado_em` | criado_em |
| `active` | activo |
| `ultima_compra` | data_ultima_compra |
| `frequencia` | frequencia_compra |
| `valor_total` | valor_total_cliente |
| `dias_distintos` | dias_com_compra |

## Fonte OLTP: Produtos

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `produto_id` | identificador_produto |
| `sku` | sku |
| `nome` | nome_produto |
| `categoria` | categoria |
| `subcategoria` | subcategoria |
| `marca` | marca |
| `preco_base` | preco_base |
| `stock_atual` | stock_actual |
| `ativo` | activo |
| `active` | activo |
| `criado_em` | criado_em |
| `atualizado_em` | actualizado_em |

## Fonte OLTP: Stock

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `id` | identificador_movimento_stock |
| `sku` | sku |
| `loja` | loja |
| `quantidade` | quantidade |
| `tipo_movimento` | tipo_movimento_stock |
| `referencia` | referencia_movimento |
| `timestamp_mov` | data_hora_movimento |
| `stock_date` | data_stock |
| `delta_stock_dia` | variacao_stock_dia |
| `total_entradas` | total_entradas_stock |
| `total_saidas` | total_saidas_stock |
| `total_devolucoes` | total_devolucoes_stock |
| `n_movimentos` | numero_movimentos_stock |
| `stock_critico` | stock_critico |

## Fonte Revenda

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `snapshot_id` | identificador_snapshot_revenda |
| `snapshot_ts` | data_hora_snapshot_revenda |
| `plataforma` | plataforma_revenda |
| `external_product_id` | identificador_produto_externo |
| `sku` | sku |
| `marca` | marca |
| `categoria` | categoria |
| `colorway` | combinacao_cores |
| `tamanho` | tamanho |
| `condicao` | condicao |
| `pais_vendedor` | pais_vendedor |
| `currency` | moeda |
| `autenticidade_verificada` | autenticidade_verificada |
| `ask_price` | preco_pedido |
| `bid_price` | preco_oferta |
| `last_sale_price` | preco_ultima_venda |
| `retail_price` | preco_retalho |
| `premium_pct` | percentagem_premio |
| `num_asks` | numero_pedidos |
| `num_bids` | numero_ofertas |
| `num_vendas_30d` | numero_vendas_30_dias |
| `deadline_ask_dias` | prazo_pedido_dias |
| `volatilidade_30d` | volatilidade_30_dias |
| `price_date` | data_preco |
| `avg_ask` | preco_pedido_medio |
| `avg_bid` | preco_oferta_medio |
| `avg_last_sale` | preco_ultima_venda_medio |
| `avg_ask_eur` | preco_pedido_medio_eur |
| `avg_bid_eur` | preco_oferta_medio_eur |
| `avg_last_sale_eur` | preco_ultima_venda_medio_eur |
| `fx_rate_to_eur` | taxa_cambio_para_eur |
| `avg_premium_pct` | premio_medio_percentagem |
| `max_premium_pct` | premio_maximo_percentagem |
| `min_premium_pct` | premio_minimo_percentagem |
| `avg_volatilidade_30d` | volatilidade_media_30_dias |
| `avg_num_asks` | numero_medio_pedidos |
| `avg_num_bids` | numero_medio_ofertas |
| `total_vendas_30d` | total_vendas_30_dias |
| `n_snapshots` | numero_snapshots |

## Fonte Social

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `post_id` | identificador_publicacao |
| `plataforma` | plataforma_social |
| `timestamp` | data_hora_publicacao |
| `sku_mencionado` | sku_mencionado |
| `marca_mencionada` | marca_mencionada |
| `sentiment` | sentimento_origem |
| `hashtags` | hashtags |
| `texto` | texto_publicacao |
| `texto_snippet` | excerto_texto |
| `nome_produto_mencionado` | nome_produto_mencionado |
| `sku_ground_truth` | sku_validacao |
| `lingua` | lingua |
| `pais_utilizador` | pais_utilizador |
| `likes` | gostos |
| `shares` | partilhas |
| `comments` | comentarios |
| `saves` | guardados |
| `views` | visualizacoes |
| `user_followers` | seguidores_utilizador |
| `is_influencer` | e_influenciador |
| `is_verified` | e_verificado |
| `tem_link_produto` | tem_ligacao_produto |
| `post_date` | data_publicacao |
| `total_mentions` | total_mencoes |
| `avg_sentiment_score` | pontuacao_media_sentimento |
| `sentiment_label` | classe_sentimento |
| `avg_engagement` | envolvimento_medio |
| `engagement_rate_avg` | taxa_envolvimento_media |
| `total_likes` | total_gostos |
| `total_views` | total_visualizacoes |
| `influencer_posts` | publicacoes_influenciadores |
| `influencer_reach` | alcance_influenciadores |
| `verified_posts` | publicacoes_verificadas |
| `posts_com_link` | publicacoes_com_ligacao_produto |
| `muito_positivo_pct` | percentagem_muito_positivo |
| `positivo_pct` | percentagem_positivo |
| `neutro_pct` | percentagem_neutro |
| `negativo_pct` | percentagem_negativo |
| `muito_negativo_pct` | percentagem_muito_negativo |
| `buzz_score` | indice_interesse_social |

## Fonte Taxas de Câmbio

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `rate_date` | data_taxa |
| `base_currency` | moeda_base |
| `quote_currency` | moeda_destino |
| `rate` | taxa_cambio |
| `provider` | fornecedor_taxa |

## Campos de Tendência e Previsão

| Campo técnico | Nome de negócio em pt-PT |
|---|---|
| `fact_tendencias_produto` | facto_tendencias_produto |
| `fact_previsoes_procura` | facto_previsoes_procura |
| `resale_price_avg` | preco_medio_revenda |
| `resale_premium_pct` | premio_revenda_percentagem |
| `resale_volatilidade` | volatilidade_revenda |
| `resale_premium_max` | premio_maximo_revenda |
| `forecast_date` | data_previsao |
| `target_date` | data_prevista |
| `predicted_units` | unidades_previstas |
| `model_name` | nome_modelo |
| `run_id` | identificador_execucao |
| `mae` | erro_absoluto_medio |
| `rmse` | raiz_erro_quadratico_medio |
| `smape` | erro_percentual_absoluto_simetrico |

## Campos que Valeria a Pena Acrescentar no Futuro

Para o estado actual do projecto, os campos existentes são suficientes para demonstrar ingestão, integração, qualidade, enriquecimento, modelo dimensional, análise social, stock, revenda e previsão. Se fosse evoluir para um cenário empresarial mais realista, as adições com maior valor seriam:

- Em vendas: `order_id`, `linha_encomenda`, `devolucao`, `custo_unitario`, `promocao_id` e `margem_real`.
- Em stock: `stock_disponivel`, `stock_reservado`, `stock_fisico_inicial`, `lead_time_reposicao` e `fornecedor`.
- Em social: `url_publicacao`, `autor_id_hash`, `tipo_conteudo`, `campanha_id`, `patrocinado` e `data_captura`.
- Em revenda: `seller_rating`, `custos_envio`, `taxas_marketplace`, `regiao_marketplace` e `liquidity_score`.

Estas extensões não são obrigatórias para fechar o projecto. Elas aumentariam sobretudo a granularidade operacional e a qualidade dos indicadores de margem, disponibilidade e activação comercial.
