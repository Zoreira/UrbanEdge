# UrbanEdge Lakehouse

## Relatório Técnico-Funcional do Sistema de Suporte à Decisão

**Organização:** UrbanEdge  
**Âmbito:** Sistema de análise de dados para suporte à decisão em retalho especializado  
**Data:** 18 de maio de 2026  
**Versão:** 2.0  

---

## Resumo

O projecto UrbanEdge Lakehouse apresenta um sistema de análise de dados para suporte à decisão numa empresa de retalho especializado em sneakers, streetwear, outerwear e acessórios. A solução integra informação operacional de vendas, clientes, produtos e stock com sinais externos provenientes de mercado secundário, redes sociais e taxas de câmbio. O objectivo é transformar dados dispersos em informação consistente, auditável e útil para decisões comerciais, operacionais e de planeamento.

A arquitectura adoptada segue o paradigma lakehouse, combinando a flexibilidade de um lago de dados com a organização analítica de um data warehouse dimensional. A área Bronze preserva a informação original das fontes, a área Silver prepara e valida os dados, e a área Gold disponibiliza factos e dimensões para análise. Esta opção permite reprocessamento, rastreabilidade, integração de dados com diferentes formatos e consumo analítico estruturado.

O processo de integração contempla carga histórica inicial, ingestão incremental, processamento batch, ingestão de eventos, validação de qualidade, quarentena de registos problemáticos, auditoria e profiling. O sistema inclui ainda uma área analítica para avaliação de modelos de previsão de procura, permitindo comparar modelos, registar métricas e promover o modelo mais adequado para utilização operacional.

O resultado é uma plataforma de dados orientada para responder a questões de negócio como: quais os produtos com maior desempenho, que artigos apresentam sinais de tendência, onde existe risco de rutura de stock, que impacto têm as redes sociais na procura e que procura é previsível para os próximos períodos.

## Palavras-chave

Lakehouse; Retalho; Integração; Qualidade; Tendências; Previsão.

---

# 1. Definição do Sistema

## 1.1 Contexto de Aplicação

A UrbanEdge é uma empresa de retalho especializada em produtos de moda urbana, com foco em sneakers, streetwear, outerwear e acessórios. O mercado em que opera é estruturalmente diferente do retalho generalista: a procura é instável e reage de forma rápida a lançamentos, campanhas e movimentos culturais; os ciclos de produto são curtos, o que significa que uma janela de oportunidade perdida raramente se repete; e determinados artigos, por escassez real ou percebida, ganham valorização expressiva no mercado secundário antes mesmo de esgotarem nos canais oficiais. A decisão comercial neste contexto depende, por isso, cada vez menos de uma única fonte de informação e cada vez mais da leitura integrada de vários sinais simultâneos.

Numa operação deste tipo, os dados transaccionais internos são fundamentais, mas não são suficientes. As vendas mostram procura já realizada, enquanto as redes sociais podem antecipar interesse futuro. O stock revela capacidade de resposta operacional, enquanto o mercado de revenda indica valorização externa, escassez ou pressão de procura fora do canal oficial. As taxas de câmbio tornam-se relevantes quando preços de revenda ou fornecedores estão expressos noutras moedas.

Antes da existência de uma plataforma integrada, uma organização com este perfil tende a trabalhar com leituras parciais e fragmentadas. Os relatórios de vendas são extraídos manualmente do sistema operacional, enquanto o controlo de stock é mantido em folhas de cálculo separadas. Os preços do mercado de revenda são acompanhados de forma pontual e sem sistematização. A actividade nas redes sociais é lida de forma isolada, sem correlação com o comportamento de vendas. As previsões de procura são produzidas por análise manual, com critérios que variam por departamento. O resultado é uma organização com indicadores diferentes para o mesmo fenómeno, onde cada equipa opera com a sua própria versão da realidade.

Este cenário cria problemas de gestão. Uma equipa pode considerar um produto prioritário por vender muito, enquanto outra pode detectar que o mesmo produto já está perto de rutura. Um artigo com vendas moderadas pode estar a ganhar forte presença social e justificar compra antecipada. Um produto com elevado prémio de revenda pode representar oportunidade de campanha, renegociação com fornecedores ou reforço de sortido.

O sistema proposto responde a este contexto criando uma plataforma analítica comum. A solução organiza dados internos e externos em camadas, aplica regras de qualidade e disponibiliza informação final em estruturas preparadas para análise. A finalidade não é substituir o sistema operacional da empresa, mas criar uma camada de decisão capaz de consolidar informação, reduzir esforço manual e apoiar acções comerciais com maior evidência.

As principais áreas de decisão abrangidas são:

| Área | Necessidade de decisão |
|---|---|
| Direcção comercial | Acompanhar receita, unidades vendidas, margem estimada e evolução de vendas |
| Compras e produto | Identificar produtos emergentes, marcas relevantes e oportunidades de reposição |
| Operações e stock | Antecipar ruturas, acompanhar cobertura e priorizar abastecimento |
| Marketing | Avaliar impacto social, sentimento, engagement e campanhas |
| Planeamento | Prever procura futura e apoiar decisões de compra |
| Dados e BI | Garantir informação consistente, rastreável e reutilizável |

O caso de estudo representa, assim, uma necessidade empresarial concreta: transformar dados dispersos em conhecimento operacional e estratégico, com capacidade de validação, exploração e evolução.

## 1.2 Motivação e Objetivos do Trabalho

A motivação principal é disponibilizar à UrbanEdge um sistema que reduza decisões baseadas em intuição isolada e aumente a capacidade de decisão baseada em evidência. O retalho especializado tem elevada sensibilidade a tempo, disponibilidade e tendência. Uma decisão tardia de reposição pode resultar em perda de vendas; uma campanha mal direccionada pode desperdiçar orçamento; uma leitura incompleta da procura pode levar a excesso de stock ou ruptura em produtos críticos.

O sistema foi concebido com os seguintes objectivos:

1. Integrar dados operacionais e externos.

   A plataforma junta vendas, clientes, produtos, stock, resale, social listening e câmbio. Esta integração permite analisar o produto não apenas como item vendido, mas como entidade comercial sujeita a procura interna, pressão externa, exposição social e restrições de stock.

2. Criar uma base única e consistente para análise.

   A existência de várias fontes pode gerar métricas divergentes. O sistema reduz esse risco ao criar camadas de preparação e consumo, nas quais os dados são normalizados, validados e organizados em factos e dimensões.

3. Reduzir esforço manual de preparação de relatórios.

   A automatização do pipeline diminui a necessidade de extracções manuais, reconciliações em folhas de cálculo e cálculos repetidos por diferentes equipas. O tempo libertado pode ser usado para análise e decisão.

4. Melhorar rastreabilidade e confiança.

   Os dados são mantidos desde a origem até à camada analítica. As regras de qualidade, os logs de execução, os perfis de dados e a quarentena permitem explicar por que razão um dado avançou, foi rejeitado ou gerou aviso.

5. Apoiar decisões de stock e reposição.

   A análise de vendas, stock estimado, velocidade de esgotamento e previsão de procura permite identificar produtos com risco de rutura e priorizar reabastecimento.

6. Apoiar decisões comerciais e de marketing.

   A combinação de vendas, social listening e resale permite detectar produtos com maior relevância comercial, produtos com tendência emergente e produtos com divergência entre procura social e vendas efectivas.

7. Criar uma base para modelos analíticos.

   O sistema disponibiliza séries temporais e métricas organizadas, permitindo avaliar modelos de previsão por SKU e aplicar o modelo operacional mais adequado.

As decisões suportadas incluem:

- que produtos devem ter maior exposição comercial;
- que produtos devem ser repostos com prioridade;
- que SKUs estão a ganhar procura;
- que marcas e categorias têm maior relevância;
- que produtos justificam campanha;
- que artigos apresentam risco de rutura;
- que modelo de previsão deve ser usado por produto;
- que fontes apresentam problemas de qualidade.

Do ponto de vista empresarial, a solução procura gerar benefícios como redução de esforço manual, maior rapidez na decisão, melhor controlo de stock, menor dispersão de indicadores e maior confiança na informação disponibilizada às equipas.

## 1.3 Análise da Viabilidade do Processo

A viabilidade do projecto foi analisada tendo em conta uma questão central: a UrbanEdge precisa apenas de relatórios comerciais ou precisa de uma base de dados analítica capaz de receber fontes heterogéneas, preservar histórico e suportar reprocessamento? Se o sistema se limitasse a vendas, produtos, clientes e stock, um data warehouse tradicional seria suficiente e provavelmente mais simples de operar. No entanto, o caso de estudo inclui também dados externos de resale, texto e métricas de redes sociais, taxas de câmbio, auditoria de qualidade e uma área para testar modelos de previsão. Por esse motivo, a solução adoptada não deve ser entendida como uma substituição do data warehouse, mas como uma arquitectura lakehouse com uma camada Gold dimensional, preparada para consumo analítico.

Do ponto de vista técnico, a solução é viável porque todos os componentes usados são conhecidos, documentados e executáveis em ambiente local. A escolha de ferramentas open-source reduz dependência de fornecedores e permite validar a arquitectura sem investimento inicial em cloud. A complexidade é superior à de um warehouse clássico, mas essa complexidade é controlada pela separação em camadas, pela existência de uma entrada operacional única e pela automatização do pipeline. A primeira versão demonstra que é possível carregar histórico, processar novas entradas, validar dados, gerar tabelas analíticas e produzir previsões sem intervenção manual em cada etapa.

Do ponto de vista económico, a solução só se justifica se reduzir trabalho manual e melhorar decisões que têm impacto directo no negócio. No contexto da UrbanEdge, os custos associados a stock mal dimensionado são relevantes: comprar demasiado cedo ou em excesso imobiliza capital; comprar tarde provoca ruptura e perda de vendas. A plataforma proposta permite cruzar vendas, stock, sinais sociais e preços de revenda, dando às equipas informação mais completa antes de decidirem reposições, campanhas ou saldos. Mesmo tratando-se de uma primeira implementação, o racional económico é claro: reduzir tempo gasto em preparação de dados, diminuir decisões baseadas em informação dispersa e apoiar uma gestão de inventário mais antecipada.

Do ponto de vista operacional, a viabilidade depende de o sistema não se tornar difícil de executar. Por isso, a solução distingue a carga histórica inicial da operação diária, aplica portões de qualidade entre camadas e mantém registos de auditoria. Esta organização permite perceber onde uma execução falhou e evita que dados problemáticos avancem silenciosamente para os indicadores finais. Para uma versão empresarial, seriam ainda necessários alertas, backups, controlo de acessos, gestão de credenciais e procedimentos formais de recuperação.

Do ponto de vista dos dados, a maior condição de viabilidade é a existência de uma chave comum de análise: o produto. O sistema só tem valor se conseguir relacionar o produto vendido internamente com o produto observado no mercado secundário e mencionado nas redes sociais. Por isso, a área de referência, responsável por mapear identificadores externos para o SKU canónico, é uma peça central da solução.

Os principais riscos identificados são a qualidade irregular das fontes externas, a possível duplicação de registos em cargas incrementais, o aumento de volume ao longo do tempo e a interpretação excessivamente automática das previsões. Estes riscos foram mitigados com validação de chaves, deduplicação, profiling, quarentena e separação entre sandbox analítica e pipeline operacional. A previsão é tratada como apoio à decisão, não como ordem automática de compra.

Conclui-se que a solução é viável como primeira versão funcional. A sua adopção em produção exigiria maturidade adicional em segurança, monitorização e governação, mas a arquitectura escolhida é adequada ao objectivo do trabalho: integrar fontes distintas, preparar dados com qualidade, disponibilizar uma camada analítica comum e suportar análise de tendências.

## 1.4 Recursos e Equipa de Trabalho

O trabalho foi desenvolvido por uma equipa de quatro estudantes de Ciência de Dados. Como a equipa tem dimensão reduzida, os papéis não foram separados como numa empresa real; cada elemento acumulou responsabilidades de análise, implementação e validação. Ainda assim, para organizar o trabalho, a equipa distribuiu-se por quatro frentes principais.

Um elemento ficou mais próximo do domínio de negócio, definindo o caso de estudo, os indicadores relevantes e as decisões que o sistema deveria apoiar. Outro elemento concentrou-se na engenharia de dados, ficando responsável pela ingestão, organização das camadas e execução do pipeline. Um terceiro elemento trabalhou a componente analítica, nomeadamente a preparação das séries temporais e a avaliação dos modelos de previsão. O quarto elemento focou-se na exploração dos dados, validação de resultados, documentação e ligação entre indicadores e necessidades de decisão.

Esta divisão não pretende reproduzir uma estrutura empresarial completa, mas sim garantir que o projecto cobre as dimensões essenciais: compreensão do problema, integração de dados, análise preditiva e comunicação dos resultados. Em contexto profissional, estas responsabilidades poderiam corresponder a perfis como analista de negócio, engenheiro de dados, cientista de dados e analista de BI.

Os recursos materiais usados foram computadores pessoais, Docker para execução dos serviços, Python para desenvolvimento, PostgreSQL para simular a origem operacional, Spark para processamento, Iceberg/MinIO/Nessie para a camada lakehouse, Trino para consulta SQL e Airflow para representar a orquestração do pipeline. Esta escolha permitiu montar um ambiente completo sem depender de infraestrutura cloud paga, mantendo ao mesmo tempo ferramentas próximas das usadas em projectos reais de dados.

## 1.5 Plano de Execução do Projeto

O plano de execução foi organizado em fases progressivas. A equipa começou por definir o problema e as decisões a suportar, porque uma plataforma de dados sem perguntas de negócio claras tende a transformar-se apenas numa lista de tecnologias. Depois foi construída a base técnica, seguida da ingestão das fontes, preparação das camadas, validação de qualidade, exploração analítica e previsão.

O diagrama GANTT deve ser apresentado na versão final como figura visual. A tabela seguinte resume o planeamento usado para construir essa figura.

| Fase | Entregável | Critério de conclusão |
|---|---|---|
| Diagnóstico e requisitos | Decisões, fontes e indicadores prioritários | A equipa consegue explicar que decisões o sistema apoia |
| Desenho da arquitectura | Modelo de camadas e fluxo de integração | A solução distingue ingestão, preparação, consumo e auditoria |
| Construção das fontes | Origem operacional e fontes externas simuladas | Dados disponíveis para carga inicial |
| Ingestão e Bronze | Dados preservados por fonte | As fontes principais aparecem no lago |
| Silver e referência | Dados normalizados e mapeados por SKU | Entidades consistentes e reutilizáveis |
| Gold dimensional | Factos e dimensões de análise | Consultas analíticas respondem às perguntas do negócio |
| Qualidade e auditoria | Portões, profiling e quarentena | Falhas são detectadas e registadas |
| Sandbox e previsão | Avaliação de modelos e forecast | Métricas e previsões ficam disponíveis |
| Documentação e validação final | Relatório, testes e demonstração | Execução ponta a ponta reproduzível |

As fases foram parcialmente sobrepostas. Enquanto a ingestão era estabilizada, a equipa foi antecipando a modelação Gold e a preparação das métricas. Esta sobreposição foi necessária porque o projecto tinha prazo limitado e porque algumas decisões, como o grão das tabelas de factos, dependiam de compreender simultaneamente as fontes e as perguntas analíticas.

---

# 2. Levantamento e Análise de Requisitos

## 2.1 Método Adotado

O levantamento de requisitos foi conduzido a partir das decisões que a empresa precisa de suportar. Em vez de começar pelas ferramentas, o processo começou pelas perguntas de negócio. Esta abordagem está alinhada com princípios de sistemas de suporte à decisão e de data warehousing, nos quais a modelação deve reflectir processos de decisão e necessidades dos utilizadores.

Foram considerados cinco perfis principais:

| Perfil | Necessidades principais |
|---|---|
| Direcção comercial | Receita, unidades, margem estimada, top produtos e evolução temporal |
| Compras e produto | Tendências, marcas relevantes, pressão de resale e previsão |
| Operações e stock | Stock estimado, cobertura, rotação e risco de rutura |
| Marketing | Buzz social, sentimento, engagement e influência |
| Dados e BI | Qualidade, rastreabilidade, exploração SQL e métricas certificadas |

O método adoptado incluiu:

1. identificação das decisões recorrentes;
2. transformação dessas decisões em perguntas analíticas;
3. identificação dos dados necessários para responder a cada pergunta;
4. definição de métricas e grão de análise;
5. definição de fontes e processos de integração;
6. validação através de execução do pipeline;
7. validação negativa com injecção de erros controlados.

Exemplos de perguntas levantadas:

- Quais os produtos com maior receita por dia e loja?
- Que produtos estão a ganhar procura face à semana anterior?
- Que SKUs têm elevado buzz social mas ainda poucas vendas?
- Que produtos apresentam prémio de revenda relevante?
- Que artigos têm stock estimado baixo e procura crescente?
- Que forecast existe para os próximos dias?
- Que dados foram rejeitados por falhas de qualidade?

Este método garante que cada componente técnico tem ligação com uma necessidade funcional.

## 2.2 Organização dos Requisitos Levantados

Os requisitos foram organizados por natureza: funcionais, de dados, de qualidade, não funcionais e analíticos.

| ID | Requisito funcional | Prioridade | Justificação |
|---|---|---|---|
| RF01 | Integrar vendas, clientes, produtos e stock | Alta | São as entidades centrais da operação |
| RF02 | Suportar processamento incremental | Alta | Evita recarregamentos completos e aproxima o sistema da operação diária |
| RF03 | Integrar dados de resale | Alta | Permite medir valorização externa e escassez |
| RF04 | Integrar dados sociais | Alta | Permite captar sinais de tendência não visíveis nas vendas |
| RF05 | Integrar taxas de câmbio | Média | Necessário para normalizar preços internacionais |
| RF06 | Criar área Bronze | Alta | Preserva dados originais e suporta reprocessamento |
| RF07 | Criar área Silver | Alta | Normaliza e valida dados para reutilização |
| RF08 | Criar área Gold | Alta | Disponibiliza modelo analítico para consumo |
| RF09 | Implementar qualidade e quarentena | Alta | Evita propagação de dados inválidos |
| RF10 | Implementar forecast | Média | Apoia planeamento de procura |
| RF11 | Implementar sandbox analítica | Média | Permite testar modelos sem alterar automaticamente a operação |

Requisitos de dados:

| Entidade | Campos essenciais | Observações |
|---|---|---|
| Venda | transacção, data, loja, SKU, quantidade, preço, total, canal | Base das métricas comerciais |
| Produto | SKU, marca, categoria, subcategoria, preço, estado | Dimensão central de análise |
| Cliente | ID, segmento, cidade, contacto anonimizado | Suporta análise de cliente e RFM |
| Stock | SKU, loja, quantidade, movimento, data | Suporta risco de rutura |
| Resale | produto externo, preço, moeda, premium, plataforma | Suporta leitura de mercado secundário |
| Social | post, data, SKU, sentimento, likes, shares, alcance | Suporta buzz e marketing |
| FX | data, moeda base, moeda destino, taxa, provider | Suporta conversão monetária |

Requisitos de qualidade:

| Regra | Severidade | Tratamento |
|---|---|---|
| Venda sem identificador | Crítica | Rejeição/quarentena |
| Venda sem SKU | Crítica | Rejeição/quarentena |
| Produto sem SKU | Crítica | Rejeição/quarentena |
| Total negativo em venda | Crítica | Bloqueio antes da Gold |
| Taxa de câmbio menor ou igual a zero | Crítica | Rejeição/quarentena |
| Duplicados no grão analítico | Crítica | Bloqueio |
| Forecast vazio por falta de histórico | Aviso | Aceite em volumes pequenos |

Requisitos não funcionais:

| Requisito | Justificação |
|---|---|
| Rastreabilidade | Necessária para explicar indicadores e rejeições |
| Reprocessamento | Necessário quando regras de negócio mudam |
| Modularidade | Permite evoluir fontes e transformações |
| Escalabilidade | Permite crescer em histórico e volume |
| Observabilidade | Permite operar e diagnosticar falhas |
| Segurança futura | Necessária em ambiente produtivo |

## 2.3 Análise e Validação Geral dos Requisitos

A validação dos requisitos foi feita através da execução de cenários representativos. O sistema foi verificado em execução reduzida, execução com histórico suficiente para forecast, execução incremental e execução com erros controlados.

| Cenário | Finalidade | Resultado esperado |
|---|---|---|
| Execução pequena | Confirmar funcionamento ponta a ponta | Camadas aprovadas, forecast pode ficar vazio |
| Execução com 30 dias | Confirmar análise temporal e forecast | Previsões geradas por SKU |
| Execução incremental | Confirmar actualização sem recarga total | Bootstrap saltado e CDC processado |
| Execução com erros | Confirmar portões e quarentena | Pipeline bloqueado e erros registados |
| Sandbox de modelos | Confirmar avaliação separada | Métricas de modelos registadas |

Durante a validação foram identificados pontos de melhoria e aplicadas correcções conceptuais:

- as taxas de câmbio passaram a entrar primeiro na Bronze e depois na Silver;
- a opção configurável de destino de FX foi removida para simplificar a operação;
- a classificação social pesada deixou de ser executada no bootstrap;
- a sandbox de modelos foi separada do pipeline operacional;
- a promoção de modelos passou a ser explícita;
- a auditoria passou a incluir profiling de dados;
- os logs operacionais foram simplificados para melhorar leitura.

A análise dos requisitos confirma que o sistema cobre as necessidades principais da organização. Existem, contudo, extensões recomendadas para versões futuras: dashboards finais, e-commerce separado, clickstream, modelo de encomendas multi-artigo, segurança de produção e catálogo formal de dados.

---

# 3. Implementação do Sistema de Análise

## 3.1 Apresentação Geral

O sistema implementado organiza o processo de análise em três grandes momentos: recepção dos dados, preparação dos dados e disponibilização para decisão. A recepção corresponde à camada Bronze, onde a informação é guardada próxima da forma como chega das fontes. A preparação corresponde à camada Silver, onde se corrigem tipos, normalizam datas, removem registos inválidos e se resolvem identificadores de produto. A disponibilização corresponde à camada Gold, onde os dados já estão agregados em factos e dimensões, prontos para análise e para alimentar modelos.

A opção por uma arquitectura lakehouse foi tomada porque o problema não se limita a relatórios de vendas. A UrbanEdge precisa de cruzar dados transaccionais com sinais externos, alguns deles semi-estruturados ou textuais. Um warehouse clássico seria adequado para a camada final, mas menos confortável para preservar dados de origem e permitir reprocessamento. Um lago de dados puro, por outro lado, seria flexível, mas poderia dificultar a criação de indicadores consistentes para o negócio. A solução adoptada procura equilibrar estes dois lados: mantém dados reprocessáveis nas camadas iniciais e cria, na Gold, uma estrutura dimensional semelhante à de um data warehouse.

| Critério | Lago de dados | Data warehouse | Lakehouse adoptado |
|---|---|---|---|
| Preservação de dados originais | Forte | Limitada | Forte |
| Modelo dimensional | Fraco por defeito | Forte | Forte na Gold |
| Reprocessamento | Forte | Dependente do ETL | Forte |
| Qualidade governada | Variável | Forte | Forte com portões |
| Suporte a ML | Forte | Variável | Forte |
| Exploração SQL | Variável | Forte | Forte com Trino |

Na prática, a plataforma junta uma origem operacional, fontes externas simuladas, uma área de armazenamento em camadas, motores de processamento e consulta, portões de qualidade e uma pequena sandbox analítica. A camada Gold é a área que os utilizadores de negócio devem conhecer; as camadas anteriores existem para garantir rastreabilidade, qualidade e capacidade de evolução.

## 3.2 Fontes de Dados

As fontes foram seleccionadas para representar os principais sinais que influenciam a decisão no retalho especializado.

| Fonte | Tipo | Frequência analítica | Utilidade |
|---|---|---|---|
| Vendas | Transaccional | Histórica e incremental | Mede procura realizada |
| Clientes | Transaccional | Histórica e incremental | Suporta segmentação |
| Produtos | Referencial operacional | Histórica e incremental | Define catálogo e atributos |
| Stock | Operacional | Histórica e incremental | Mede disponibilidade |
| Resale | Snapshot externo | Diário | Mede valorização e escassez |
| Social | Eventos/texto | Streaming com micro-batch configurável | Mede buzz e sentimento |
| FX | API/fallback | Diário | Normaliza moedas |

A fonte operacional contém vendas, clientes, produtos e stock. Estes dados representam a actividade interna da empresa e são essenciais para qualquer análise comercial. As vendas fornecem receita, unidades e canais; o stock permite avaliar disponibilidade; os produtos permitem agrupar por marca e categoria; os clientes permitem análise de comportamento.

O CDC via Debezium/Kafka representa a necessidade de actualização incremental. Em vez de recarregar diariamente toda a origem, o sistema pode processar alterações. Esta opção está alinhada com boas práticas de pipelines de dados, pois reduz carga sobre a origem e melhora eficiência.

A fonte de resale representa o mercado secundário. A sua utilidade está em captar sinais externos, nomeadamente premium de preço, procura fora do canal oficial e escassez percebida. Um produto com premium elevado pode indicar oportunidade comercial mesmo que as vendas internas ainda não estejam no máximo.

A fonte social representa o interesse de mercado. Menções, sentimento, engagement e alcance ajudam a detectar produtos em ascensão. O sistema não assume que buzz social equivale automaticamente a venda; usa esse sinal como complemento. Neste caso, a fonte social é tratada como fluxo contínuo porque os posts são eventos voláteis e podem perder relevância rapidamente. A ingestão em micro-batches curtos permite preservar os posts na Bronze e refrescar as métricas sociais com baixa latência, sem obrigar o sistema a processar mensagem a mensagem.

As taxas de câmbio são tratadas como fonte externa pequena, mas relevante. Entram numa tabela Bronze de fotografia original e passam para uma tabela Silver validada. Isto permite usar FX em conversões de preço sem perder rastreabilidade.

A frequência das fontes foi definida segundo a sua natureza:

| Fonte | Ingestão | Processamento analítico |
|---|---|---|
| Operacional | Contínua/incremental | Diário |
| Resale | Diário | Diário |
| Social | Streaming, micro-batch de 5 minutos | Intradiário, com grão diário por SKU |
| FX | Diário | Diário |
| Forecast | Após Gold | Diário |

Esta decisão evita dois extremos: não se espera pelo dia seguinte para conhecer sinais sociais relevantes, mas também não se recalcula a plataforma inteira por cada post. O intervalo de 5 minutos é uma escolha operacional configurável. Se a empresa quiser reduzir custo, pode passar para 15 minutos ou 1 hora; se quiser maior sensibilidade a campanhas, pode reduzir o intervalo.

## 3.3 Área de Preparação de dados

A área de preparação é composta pelas camadas Bronze e Silver, complementadas pela área Reference e pelas tabelas de auditoria. Esta organização segue a lógica dos lagos de dados e lakehouses: manter uma área de recepção próxima das fontes, uma área de preparação validada e uma área de consumo analítico.

A camada Bronze preserva a informação original ou pouco transformada. O objectivo é manter a rastreabilidade e permitir reprocessamento. Nesta camada, os dados ainda não são considerados prontos para consumo de negócio. São mantidos identificadores externos, timestamps de ingestão, operações CDC e campos técnicos úteis para auditoria.

Tabelas Bronze principais:

- `bronze.vendas_cdc`
- `bronze.stock_cdc`
- `bronze.clientes_cdc`
- `bronze.produtos_cdc`
- `bronze.resale_prices`
- `bronze.social_posts`
- `bronze.taxas_cambio_raw`

A camada Silver transforma os dados em entidades reutilizáveis. Aqui são aplicadas regras como normalização de tipos, validação de datas, remoção de deletes, deduplicação, mapeamento de SKUs e agregações diárias. A Silver representa a área de preparação governada.

Tabelas Silver principais:

- `silver.vendas_normalizadas`
- `silver.clientes_normalizados`
- `silver.produtos_normalizados`
- `silver.stock_diario`
- `silver.precos_revenda_diarios`
- `silver.sentimento_social_diario`
- `silver.taxas_cambio`

A área Reference contém informação de correspondência entre identificadores. A tabela mais importante é `reference.mapa_ids_produto`, que permite associar IDs de origem, IDs externos de resale e menções sociais ao SKU canónico. Esta área é essencial para conformar dimensões, um princípio central em data warehousing dimensional.

A área de auditoria e quarentena suporta controlo operacional:

- `audit.ingestion_log`: histórico de execuções e resultado dos portões;
- `audit.data_profile`: perfis de volume, nulos, duplicados e estatísticas;
- `audit.ml_model_registry`: modelos promovidos para forecast;
- `quarantine.rejected_records`: registos rejeitados e motivo.

A existência desta área é justificada por três razões:

1. A integração de dados envolve fontes com ritmos e formatos diferentes.
2. Dados inválidos não devem desaparecer sem explicação.
3. A empresa precisa de saber se os dados usados em dashboards foram validados.

Nesta solução, a Bronze aproxima-se do princípio de schema-on-read porque preserva a fonte e evita transformar demasiado cedo. A Silver e a Gold aplicam schema-on-write, porque passam a representar contratos de dados com nomes, tipos, regras e grão definidos. Esta combinação permite flexibilidade no início e confiança no consumo.

## 3.4 Área de Dados do Sistema de Análise

A área de dados do sistema de análise corresponde à camada Gold. Esta camada está organizada segundo princípios de modelação dimensional, conforme recomendado por Kimball, Ross, Golfarelli e Rizzi. O objectivo é disponibilizar dados preparados para exploração por dashboards, SQL e modelos.

Factos:

| Tabela | Grão | Utilidade |
|---|---|---|
| `fact_vendas_diarias` | data, SKU, loja | Receita, unidades, transacções, margem e ticket |
| `fact_tendencias_produto` | data, SKU, loja | Buzz, crescimento, aceleração, resale e stock crítico |
| `fact_stock_diario` | data, SKU, loja | Stock estimado, cobertura, rotação e alertas |
| `fact_social_produto_diario` | data, SKU | Menções, sentimento, engagement e alcance |
| `fact_previsoes_procura` | execução, SKU, data futura | Previsão de procura |
| `fact_avaliacao_modelos` | execução, SKU, modelo | Métricas de validação dos modelos |

Dimensões:

| Dimensão | Conteúdo | Utilidade |
|---|---|---|
| `dim_produto` | SKU, marca, categoria, subcategoria, preço e tipo | Análise por produto e categoria |
| `dim_marca` | marca, origem, segmento e tier | Análise por marca |
| `dim_loja` | loja, cidade, região e canal | Análise geográfica e por canal |
| `dim_tempo` | data, semana, mês, trimestre, estação e feriados | Análise temporal |
| `dim_cliente` | cliente, segmento, cidade e métricas RFM | Análise de cliente |

O grão foi definido explicitamente em cada tabela de factos. Esta decisão é essencial para evitar duplicações e interpretações erradas. Por exemplo, `fact_vendas_diarias` não representa uma transacção individual; representa a agregação diária por SKU e loja. Já `fact_previsoes_procura` representa previsões por execução, SKU e data futura.

A camada Gold foi preparada para responder a perguntas como:

- Qual foi a receita por SKU e loja?
- Que produtos cresceram face à semana anterior?
- Que produtos têm buzz elevado?
- Que produtos têm stock crítico?
- Que marcas concentram maior receita?
- Que procura é prevista para os próximos dias?
- Que modelo teve melhor desempenho por SKU?

A adopção de factos e dimensões melhora a usabilidade para BI. Os utilizadores não precisam de conhecer todos os detalhes da ingestão; consultam tabelas finais com significado de negócio.

## 3.5 O Processo de Integração de Dados

O processo de integração foi organizado como um pipeline por camadas. A lógica é simples: primeiro os dados entram no sistema, depois são validados e normalizados, e só no fim são agregados para consumo. Esta separação reduz o risco de misturar regras de negócio com a ingestão e permite repetir transformações quando uma regra muda.

O pipeline começa por verificar se já existe histórico no lakehouse. Quando o lago está vazio, é executado o bootstrap histórico, que carrega vendas, clientes, produtos, stock e fontes externas simuladas para a Bronze. Nas execuções seguintes, a carga histórica é ignorada e o sistema passa para o modo incremental. Esta distinção evita duplicar dados: a carga inicial representa o passado; a execução incremental representa apenas as alterações posteriores.

Depois da ingestão, a camada Bronze é validada. Se os dados mínimos existirem e não forem detectados problemas críticos, o processo avança para Silver. A Silver aplica regras de preparação: converte datas, normaliza moedas, filtra operações eliminadas, resolve identificadores de produto e agrega alguns dados ao grão diário. Só depois a Gold é construída, já com factos e dimensões orientados a análise.

O modelo BPMN do processo deve ser incluído na versão final como figura exportada a partir de BPMN.io ou Bizagi. O modelo preparado para o projecto encontra-se em `docs/bpmn/urbanedge_arquitetura_lakehouse.bpmn` e representa: evento de início, gateway de decisão entre bootstrap e incremental, tarefas de ingestão por fonte, portões Bronze/Silver/Gold, eventos de erro para quarentena e evento final de disponibilização dos dados certificados.

O mapa source-to-target seguinte usa nomes concretos de campos e tabelas porque esta é a parte do relatório onde a rastreabilidade deve ser demonstrada. Nas restantes secções, os nomes físicos são evitados sempre que não acrescentam clareza.

| Campo origem | Origem | Transformação aplicada | Destino |
|---|---|---|---|
| `transaction_id` | `public.vendas` | Preservado como identificador da venda | `bronze.vendas_cdc.transaction_id` e `silver.vendas_normalizadas.transaction_id` |
| `data_venda` | `public.vendas` | Conversão para data válida; rejeição se inválida | `silver.vendas_normalizadas.sale_date` |
| `loja` | `public.vendas` | Normalização do identificador de loja | `silver.vendas_normalizadas.store` |
| `produto_id` | `public.vendas` | Mapeamento para SKU canónico através da área Reference | `silver.vendas_normalizadas.sku` |
| `sku` | `public.vendas` | Usado como SKU quando já vem preenchido | `silver.vendas_normalizadas.sku` |
| `cliente_id` | `public.vendas` | Preservado para análise de cliente | `silver.vendas_normalizadas.customer_id` |
| `quantidade` | `public.vendas` | Validação numérica e renomeação | `silver.vendas_normalizadas.quantity` |
| `preco_unitario` | `public.vendas` | Validação numérica e renomeação | `silver.vendas_normalizadas.unit_price` |
| `desconto_pct` | `public.vendas` | Validação de intervalo e renomeação | `silver.vendas_normalizadas.discount_pct` |
| `total` | `public.vendas` | Rejeição de valores nulos ou negativos | `silver.vendas_normalizadas.total` |
| `__op`, `__deleted` | Eventos CDC | Exclusão de operações eliminadas antes da Silver | Não avança para consumo quando representa delete |
| `sku`, `loja`, `quantidade`, `timestamp_mov` | `public.stock` | Agregação diária por produto e loja | `silver.stock_diario` |
| `external_product_id` | Resale | Mapeamento para SKU canónico | `silver.precos_revenda_diarios.sku` |
| `snapshot_ts` | Resale | Conversão para data do snapshot | `silver.precos_revenda_diarios.price_date` |
| `ask_price`, `bid_price`, `last_sale_price` | Resale | Agregação diária por SKU, tamanho e plataforma | `silver.precos_revenda_diarios` |
| `currency` | Resale | Ligação às taxas de câmbio por data e moeda | `silver.precos_revenda_diarios.fx_rate_to_eur` |
| `rate_date`, `base_currency`, `rate` | FX | Validação de taxa positiva e normalização da moeda | `silver.taxas_cambio` |
| `texto`, `nome_produto_mencionado` | Social | Inferência/mapeamento do produto mencionado | `silver.sentimento_social_diario.sku` |
| `sentiment`, `likes`, `shares`, `comments`, `views` | Social | Cálculo de sentimento, engagement e alcance por dia | `silver.sentimento_social_diario` |
| `sale_date`, `sku`, `store`, `quantity`, `total` | Silver vendas | Agregação por data, produto e loja | `gold.fact_vendas_diarias` |
| Vendas, social, resale e stock preparados | Silver | Combinação de sinais comerciais e externos | `gold.fact_tendencias_produto` |

Este mapeamento mostra que a integração não é apenas uma cópia de tabelas. O produto é conformado entre fontes, as moedas são normalizadas para EUR, os dados sociais são transformados em métricas agregadas, e as vendas são consolidadas no grão necessário para análise. A camada Gold deixa de representar eventos individuais e passa a representar indicadores de decisão.

O tratamento de erros distingue problemas recuperáveis, problemas de qualidade e avisos analíticos. Uma falha temporária na API de câmbio pode ser compensada por fallback determinístico. Uma venda sem identificador, sem SKU ou com total negativo não deve avançar para Gold sem registo de rejeição. Já um forecast vazio por falta de histórico é tratado como aviso, porque em volumes pequenos é esperado que não existam dados suficientes para treinar modelos.

---

# 4. Exploração e Análise de Dados

## 4.1 Organização geral do sistema de dashboarding

A organização proposta para dashboarding segue as necessidades dos perfis de decisão. A camada Gold fornece tabelas preparadas para consumo por ferramentas de BI. A exploração deve estar organizada em painéis temáticos, evitando dashboards demasiado genéricos.

Painéis recomendados:

| Painel | Público-alvo | Objectivo |
|---|---|---|
| Executivo | Direcção | Visão agregada de desempenho e risco |
| Comercial | Vendas e gestão de produto | Receita, unidades, marcas e categorias |
| Tendências | Compras e produto | Produtos em crescimento, buzz e resale |
| Stock | Operações | Cobertura, rotação e alertas |
| Social | Marketing | Sentimento, engagement e influência |
| Forecast | Planeamento e dados | Procura prevista e métricas de modelos |

Princípios de organização:

- cada painel deve ter um objectivo claro;
- as métricas principais devem estar visíveis no topo;
- os filtros comuns devem incluir data, loja, marca, categoria e SKU;
- os indicadores críticos devem ser destacados;
- deve ser possível passar de visão agregada para detalhe;
- as métricas devem ter definição comum e documentada.

Cadência recomendada:

| Painel | Frequência | Justificação |
|---|---|---|
| Executivo | Diária | Acompanhamento de gestão |
| Comercial | Diária | Ajuste de campanhas e prioridades |
| Tendências | Diária | Detecção de sinais emergentes |
| Stock | Diária ou intradiária | Risco operacional |
| Social | Diária | Avaliação de campanhas |
| Forecast | Diária | Planeamento de compra e reposição |

## 4.2 Serviços de exploração e análise implementados

O sistema disponibiliza dados para exploração SQL e para construção de dashboards. As queries seguintes exemplificam os serviços de análise.

Análise executiva:

```sql
SELECT
    sale_date,
    sum(revenue) AS receita,
    sum(units_sold) AS unidades,
    count(DISTINCT sku) AS skus_vendidos
FROM gold.fact_vendas_diarias
GROUP BY sale_date
ORDER BY sale_date;
```

Análise comercial:

```sql
SELECT
    p.brand,
    p.category,
    sum(v.revenue) AS receita,
    sum(v.units_sold) AS unidades
FROM gold.fact_vendas_diarias v
LEFT JOIN gold.dim_produto p ON v.sku = p.sku
GROUP BY p.brand, p.category
ORDER BY receita DESC;
```

Análise de tendências:

```sql
SELECT
    sku,
    store,
    buzz_score,
    taxa_crescimento_7d,
    resale_premium_pct,
    stock_critico
FROM gold.fact_tendencias_produto
ORDER BY buzz_score DESC
LIMIT 20;
```

Análise de stock:

```sql
SELECT
    stock_date,
    sku,
    loja,
    stock_estimado,
    cobertura_dias,
    alerta_reabastecimento
FROM gold.fact_stock_diario
ORDER BY stock_date DESC, stock_estimado ASC
LIMIT 20;
```

Análise social:

```sql
SELECT
    post_date,
    sku,
    total_mentions,
    avg_sentiment_score,
    sentiment_label,
    avg_engagement
FROM gold.fact_social_produto_diario
ORDER BY post_date DESC, total_mentions DESC
LIMIT 20;
```

Análise de forecast:

```sql
SELECT
    sku,
    ds,
    model_name,
    yhat,
    yhat_lower,
    yhat_upper
FROM gold.fact_previsoes_procura
ORDER BY sku, ds;
```

Estes serviços permitem que as áreas de negócio consultem métricas sem conhecer o detalhe técnico das fontes. A camada Gold funciona como contrato de consumo.

---

# 5. O Sistema de Análise de Tendências de Aquisição de Produtos

## 5.1 Definição do problema e compreensão dos elementos de análise envolvidos.

O problema a resolver é a identificação e antecipação de tendências de aquisição de produtos. Em retalho especializado, uma tendência não resulta apenas de vendas realizadas. Um produto pode ser relevante porque vende muito, porque está a crescer rapidamente, porque tem elevado buzz social, porque valoriza no mercado secundário ou porque está prestes a esgotar.

Elementos considerados:

| Elemento | Significado para a análise |
|---|---|
| Vendas | Procura já realizada |
| Crescimento | Evolução recente da procura |
| Social | Interesse, percepção e alcance |
| Resale | Valorização externa e escassez |
| Stock | Capacidade de satisfazer procura |
| Tempo | Sazonalidade e evolução |
| Forecast | Procura provável futura |

A solução combina estes elementos para apoiar decisões. O objectivo não é criar uma classificação absoluta de “produto bom” ou “produto mau”, mas fornecer sinais que ajudem a priorizar acções.

Exemplos de leitura:

- Produto com vendas altas e stock baixo: risco operacional.
- Produto com buzz alto e vendas ainda baixas: oportunidade de campanha.
- Produto com resale premium alto e stock limitado: possível reforço de compra.
- Produto com forecast crescente: candidato a reposição antecipada.
- Produto com social negativo: requer análise antes de investimento comercial.

## 5.2 Seleção e preparação dos dados.

Os dados seleccionados para análise de tendências são:

- vendas normalizadas;
- produtos normalizados;
- stock diário;
- sentimento social diário;
- preços de revenda diários;
- taxas de câmbio;
- mapa de identificadores de produto;
- dimensão temporal.

A preparação dos dados envolve:

1. normalização de datas;
2. validação de chaves;
3. remoção de duplicados;
4. exclusão de deletes CDC;
5. mapeamento para SKU canónico;
6. conversão de moedas para EUR;
7. agregação diária;
8. cálculo de métricas de crescimento;
9. cálculo de métricas sociais;
10. cálculo de indicadores de stock;
11. construção de séries temporais.

Variáveis relevantes:

| Grupo | Variáveis |
|---|---|
| Vendas | receita, unidades, número de transacções, desconto médio |
| Social | menções, sentimento, engagement, alcance de influencers |
| Resale | preço médio, premium, volatilidade |
| Stock | stock estimado, saídas, entradas, cobertura |
| Tempo | data, semana, mês, fim-de-semana, estação |

A preparação é feita antes da modelação porque modelos e indicadores dependem directamente da qualidade da série temporal. Datas inválidas, SKUs sem mapeamento ou duplicados poderiam alterar conclusões e gerar decisões erradas.

## 5.3 Identificação e fundamentação da técnica de análise.

A análise usa duas famílias de técnicas: indicadores determinísticos e previsão temporal.

Os indicadores determinísticos são usados para medir tendências de forma interpretável:

- crescimento de vendas a 7 dias;
- aceleração de procura;
- buzz score;
- premium de resale;
- stock crítico;
- velocidade de esgotamento.

Estes indicadores foram escolhidos porque são explicáveis para as áreas de negócio. Um gestor consegue compreender por que motivo um produto aparece como prioritário: cresceu, tem buzz, tem premium, ou tem risco de rutura.

Para previsão temporal foram usados modelos simples e interpretáveis:

- último valor observado;
- média móvel de 7 dias;
- Holt-Winters.

A escolha destes modelos é adequada para uma primeira versão porque:

- funcionam com séries relativamente curtas;
- têm baixo custo operacional;
- são fáceis de explicar;
- criam uma baseline fiável;
- permitem comparação objectiva por SKU.

Modelos mais complexos podem ser introduzidos no futuro, mas só devem substituir a baseline se apresentarem melhoria consistente e explicável.

## 5.4 Construção do modelo de análise.

O modelo de análise é construído a partir da camada Gold. Para cada SKU, são agregadas as unidades vendidas por data, criando uma série temporal diária. Dias sem vendas são tratados como zero, para manter frequência regular.

O processo de forecast segue os passos:

1. leitura das vendas agregadas por SKU e data;
2. preparação da série temporal;
3. verificação de histórico mínimo;
4. avaliação ou aplicação de modelo;
5. geração de previsões;
6. gravação de resultados;
7. actualização da dimensão temporal quando necessário.

Existem dois modos de utilização:

| Modo | Finalidade |
|---|---|
| Sandbox analítica | Avaliar modelos candidatos e guardar métricas |
| Forecast operacional | Aplicar modelo promovido ou fallback operacional |

A sandbox analítica existe para evitar que experiências alterem automaticamente o pipeline diário. Um modelo só passa a ser usado operacionalmente quando é promovido. Esta separação é importante em contexto empresarial, porque reduz risco de alterações não controladas.

Na sandbox, os modelos candidatos são avaliados sobre a mesma série temporal e as métricas ficam registadas para comparação. A promoção do melhor modelo é uma decisão explícita: primeiro observam-se os resultados, depois decide-se se o modelo deve ser usado no pipeline operacional. O forecast operacional consulta o modelo promovido por SKU; se não existir modelo promovido, usa Holt-Winters como fallback. Esta solução permite evolução controlada: a operação diária continua estável, mas pode beneficiar de modelos escolhidos por desempenho.

## 5.5 Validação do desempenho do modelo.

A validação é feita com separação entre treino e validação. Para cada SKU com histórico suficiente — definido como mínimo de 14 dias de vendas — a parte final da série é reservada para teste, enquanto os modelos candidatos são treinados na porção anterior. A comparação é feita na sandbox analítica, fora do pipeline operacional, para evitar que experiências alterem automaticamente os resultados publicados.

As métricas de desempenho usadas são o MAE (erro absoluto médio em unidades), o RMSE (que penaliza erros maiores de forma quadrática) e o sMAPE (erro percentual simétrico), definido como:

$$\text{sMAPE} = \frac{100}{n} \sum_{t=1}^{n} \frac{|y_t - \hat{y}_t|}{(|y_t| + |\hat{y}_t|) / 2}$$

O sMAPE é a métrica principal de selecção porque permite comparar SKUs com volumes de venda muito diferentes. Um produto que vende 2 unidades por dia e outro que vende 200 não são comparáveis em termos de MAE absoluto; o sMAPE normaliza essa diferença.

Os valores finais devem ser preenchidos após a execução definitiva com histórico suficiente. A tabela seguinte fica reservada para os resultados reais da sandbox:

| Indicador | Valor a preencher após execução final |
|---|---|
| Número de SKUs avaliados | A preencher |
| Número total de avaliações de modelo | A preencher |
| Melhor modelo mais frequente | A preencher |
| MAE médio do modelo seleccionado | A preencher |
| RMSE médio do modelo seleccionado | A preencher |
| sMAPE médio do modelo seleccionado | A preencher |

Para além da síntese global, deve ser incluída uma amostra de SKUs representativos. Esta amostra deve conter pelo menos um SKU em que Holt-Winters seja o melhor modelo, um SKU em que a média móvel seja suficiente e um SKU em que o último valor observado seja competitivo. Essa comparação é mais útil do que apresentar apenas o melhor resultado, porque mostra que a escolha do modelo depende do comportamento da série.

| SKU | Modelo | MAE | RMSE | sMAPE (%) | Seleccionado |
|---|---:|---:|---:|---:|---|
| A preencher | A preencher | A preencher | A preencher | A preencher | A preencher |
| A preencher | A preencher | A preencher | A preencher | A preencher | A preencher |
| A preencher | A preencher | A preencher | A preencher | A preencher | A preencher |

A consulta a utilizar depois da execução final é:

```sql
SELECT
    sku,
    model_name,
    selected,
    ROUND(mae, 2) AS mae,
    ROUND(rmse, 2) AS rmse,
    ROUND(smape, 2) AS smape_pct
FROM gold.fact_avaliacao_modelos
ORDER BY sku, smape ASC;
```

Para obter a síntese por modelo, pode ser usada a seguinte consulta:

```sql
SELECT
    model_name,
    COUNT(*) AS avaliacoes,
    ROUND(AVG(mae), 3) AS mae_medio,
    ROUND(AVG(rmse), 3) AS rmse_medio,
    ROUND(AVG(smape), 3) AS smape_medio
FROM gold.fact_avaliacao_modelos
GROUP BY model_name
ORDER BY smape_medio;
```

Critérios de validação aplicados:

- o SKU deve ter pelo menos 14 dias de histórico para entrar na sandbox;
- todos os modelos candidatos são avaliados na mesma janela de validação;
- as métricas são registadas por execução, SKU e modelo na tabela de auditoria;
- o modelo com menor sMAPE é marcado como seleccionado e pode ser promovido para o registo de modelos;
- a promoção para forecast operacional é explícita e requer confirmação via script de promoção.

Esta abordagem garante que a escolha do modelo não é arbitrária nem automática. A decisão fica registada, auditável e reversível — se um modelo promovido produzir resultados anómalos em produção, é possível consultar as métricas históricas e promover o modelo alternativo.

## 5.6 Avaliação dos resultados.

Os resultados do sistema devem ser avaliados em duas dimensões: utilidade de negócio e qualidade técnica. Esta separação é intencional: um sistema pode ser tecnicamente correcto mas analiticamente inútil, ou analiticamente relevante mas tecnicamente frágil. O objectivo é que ambas as dimensões se reforcem mutuamente.

Do ponto de vista de negócio, o sistema responde às perguntas que motivaram o projecto. É possível identificar produtos prioritários para reposição através da combinação de `cobertura_dias` baixa e `taxa_crescimento_7d` positiva em `fact_stock_diario` e `fact_tendencias_produto`. É possível detectar produtos com procura emergente que ainda não converteu em vendas, comparando o `buzz_score` em `fact_social_produto_diario` com `units_sold` em `fact_vendas_diarias`. É possível acompanhar a valorização no mercado secundário e correlacioná-la com stock disponível, identificando produtos onde o prémio de resale é elevado e o stock interno é crítico — um sinal de oportunidade de reforço de compra ou campanha de comunicação. E é possível planear campanhas com base em dados concretos de engagement e alcance por produto, em vez de intuição sobre o que está "em alta".

Do ponto de vista técnico, os resultados demonstram que a arquitectura é funcional quando a execução ponta a ponta termina com Bronze, Silver e Gold aprovadas. A integração de fontes heterogéneas — operacional, resale, social e FX — num modelo dimensional coerente é o principal resultado de engenharia. Os portões de qualidade devem ser lidos como parte do resultado: eles demonstram que o sistema não se limita a produzir tabelas, mas também verifica se os dados cumprem condições mínimas antes de avançarem para consumo.

Uma limitação importante a reconhecer é que os resultados são obtidos com dados simulados. A geração de vendas introduz padrões controlados, como sazonalidade semanal e variações por produto. Isto é útil para testar o pipeline e confirmar que os modelos reagem a padrões temporais, mas não substitui validação com dados reais. Com dados reais, a sazonalidade pode ser menos regular, os volumes podem ser mais esparsos, e o ranking entre modelos pode mudar. Por isso, a promoção de modelos deve ser um processo recorrente e não uma decisão única feita em fase de desenvolvimento.

A previsão não deve ser interpretada como decisão automática de compra. O forecast é um sinal que deve ser cruzado com stock disponível, lead time de fornecedores, margem por produto, campanhas planeadas e contexto comercial. Algumas leituras úteis a partir dos resultados actuais: um SKU com forecast crescente, buzz elevado e stock abaixo de cinco dias de cobertura é um candidato óbvio a reposição prioritária; um SKU com stock alto, forecast estável e baixo engagement não justifica reforço imediato; um SKU com resale premium acima de 30% e vendas internas baixas pode indicar comunicação insuficiente ou canal inadequado. Estas leituras são o que transforma a plataforma de uma colecção de tabelas num instrumento de decisão.

O sistema cria, portanto, uma base prática para decisões mais informadas, mantendo a intervenção humana como parte essencial do processo. A responsabilidade de interpretar os sinais e tomar decisões continua a pertencer às equipas de negócio — o que o sistema faz é disponibilizar essa informação de forma consistente, rastreável e actualizada.

---

# 6. Conclusões e Trabalho Futuro

## 6.1 Conclusões

O sistema UrbanEdge Lakehouse implementa uma plataforma de análise de dados adequada a uma operação de retalho especializado. A solução integra dados internos e externos, organiza-os em camadas, aplica qualidade e disponibiliza informação final em modelo dimensional.

Aspectos positivos:

- arquitectura coerente com princípios de lakehouse;
- separação clara entre recepção, preparação e consumo;
- integração de dados operacionais, social, resale e câmbio;
- suporte a bootstrap e incremental;
- validação por portões de qualidade;
- quarentena e auditoria;
- profiling de dados;
- modelo dimensional orientado a BI;
- área analítica para avaliação de modelos;
- forecast operacional com promoção controlada.

Aspectos a melhorar:

- ligação a fontes reais;
- implementação de dashboards finais;
- ambiente produtivo com segurança e monitorização;
- modelo de vendas com encomendas e linhas;
- fonte e-commerce separada;
- clickstream;
- validação do forecast com histórico real mais longo.

A avaliação geral é positiva. A solução representa uma fundação sólida para evoluir para uma plataforma empresarial de dados. A passagem a produção exigiria trabalho adicional, mas a arquitectura e os processos principais já estão definidos.

## 6.2 Trabalho Futuro

As principais melhorias recomendadas são:

1. Ligar fontes reais.

   A próxima fase deve ligar o sistema a um extracto real de vendas, produtos e stock, ainda que limitado, para comparar resultados com relatórios existentes.

2. Implementar dashboards finais.

   Devem ser criados painéis numa ferramenta de BI, usando a camada Gold como fonte certificada.

3. Separar encomendas e linhas de venda.

   A versão actual representa cada venda como linha de SKU. Uma versão mais completa deve separar cabeçalho de encomenda e linhas de artigos.

4. Criar fonte e-commerce dedicada.

   O canal online deve evoluir para fonte própria, com encomendas, carrinhos, devoluções e pagamentos.

5. Adicionar clickstream.

   Eventos de navegação, pesquisa e add-to-cart permitiriam antecipar intenção de compra antes da venda.

6. Evoluir forecast.

   Devem ser testados modelos com variáveis externas, como social, stock, resale, campanhas e calendário.

7. Reforçar governação.

   Recomenda-se catálogo de dados, responsáveis por métrica, glossário e políticas de acesso.

8. Reforçar operação.

   Uma versão produtiva deve incluir alertas, monitorização, backups, gestão de credenciais e SLAs.

Roadmap recomendado:

| Horizonte | Iniciativa | Resultado esperado |
|---|---|---|
| 0-1 mês | Piloto com dados reais limitados | Validação de indicadores |
| 1-2 meses | Dashboards prioritários | Utilização por equipas de negócio |
| 2-3 meses | Observabilidade e alertas | Operação controlada |
| 3-4 meses | Modelo de encomendas | Representação comercial mais realista |
| 4-6 meses | Forecast avançado | Melhor capacidade preditiva |
| 6+ meses | Governação empresarial | Escala para mais domínios |

---

# 7. Bibliografia

Amazon Web Services. (n.d.). *What is a data pipeline?* https://aws.amazon.com/what-is/data-pipeline/

Analytics8. (n.d.). *Data lakehouse explained: Building a modern and scalable data architecture*. https://www.analytics8.com/blog/data-lakehouse-explained-building-a-modern-and-scalable-data-architecture/

BPMN. (n.d.). *Business Process Model and Notation*. https://www.bpmn.org/

Chen, H., Mao, S., & Liu, Y. (2014). *Big data: A survey*. Springer.

Densmore, J. (2021). *Data pipelines pocket reference: Moving and processing data for analytics*. O’Reilly Media.

Freund, J., & Rücker, B. (2012). *Real-life BPMN: Using BPMN 2.0 to analyze, improve, and automate processes in your company*. CreateSpace Independent Publishing Platform.

Golfarelli, M., Maio, D., & Rizzi, S. (1998). The dimensional fact model: A conceptual model for data warehouses. *International Journal of Cooperative Information Systems*.

Golfarelli, M., & Rizzi, S. (2009). *Data warehouse design: Modern principles and methodologies*. McGraw-Hill Osborne Media.

Gorelik, A. (2019). *The enterprise big data lake*. O’Reilly Media.

Google Cloud. (n.d.). *What is big data?* https://cloud.google.com/learn/what-is-big-data

Gupta, S., & Giri, V. (2018). *Practical enterprise data lake insights: Handle data-driven challenges in an enterprise big data lake*. Apress.

IBM. (n.d.). *What is a data pipeline?* https://www.ibm.com/think/topics/data-pipeline

IBM. (n.d.). *Data warehouse vs. data lake vs. data lakehouse*. https://www.ibm.com/think/topics/data-warehouse-vs-data-lake-vs-data-lakehouse

Inmon, W. H., Haines, P., & Srivastava, R. (2024). *A methodology for building the data lakehouse*. Technics Publications.

Inmon, W. H., & Srivastava, R. (2022). *The data lakehouse architecture*. Technics Publications.

Kimball, R., & Caserta, J. (2004). *The data warehouse ETL toolkit: Practical techniques for extracting, cleaning, conforming, and delivering data*. Wiley.

Kimball, R., & Ross, M. (2013). *The data warehouse toolkit: The definitive guide to dimensional modeling* (3rd ed.). Wiley.

Kleppmann, M. (2023). *Designing data-intensive applications* (2nd ed.). O’Reilly Media.

Marz, N., & Warren, J. (2015). *Big data: Principles and best practices of scalable realtime data systems*. Manning Publications.

Microsoft. (n.d.). *Lakehouse overview*. https://learn.microsoft.com/pt-pt/fabric/data-engineering/lakehouse-overview

Object Management Group. (2014). *Business Process Model and Notation (BPMN), version 2.0.2*. https://www.omg.org/spec/BPMN/2.0.2/PDF

Oliveira, J., Oliveira, H., & Belo, O. (2021). *Using BPMN for ETL conceptual modelling: A case study*. Material de apoio da unidade curricular.

Oracle. (n.d.). *What is a data lakehouse?* https://www.oracle.com/big-data/what-is-data-lakehouse/

Reis, J., & Housley, M. (2022). *Fundamentals of data engineering: Plan and build robust data systems*. O’Reilly Media.

Sharma, B. (2018). *Architecting data lakes* (2nd ed.). O’Reilly Media.

Sherman, R. (2014). *Business intelligence guidebook: From data integration to analytics*. Morgan Kaufmann.

Thalpati, G. A. (2024). *Practical lakehouse architecture: Designing and implementing modern data platforms at scale*. O’Reilly Media.

White, S. A. (2006). *Introduction to BPMN*. IBM Corporation.
