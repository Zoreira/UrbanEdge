# BPMN UrbanEdge

Esta pasta guarda os processos principais em BPMN 2.0 XML, como codigo
versionavel.

Ficheiros:

- `urbanedge_arquitetura_lakehouse.bpmn`: ficheiro principal de entrega. Contem
  um unico processo (`Proc_UE`) com um cenario conceptual para o processo de
  integracao de dados UrbanEdge. O mesmo ficheiro inclui a vista end-to-end e
  folhas de detalhe para os subprocessos expansiveis.
- `build_bpmn.py`: gerador do BPMN principal, com lanes e BPMNDI.

Ficheiros BPMN detalhados que possam existir nesta pasta, como diagramas
separados por camada, devem ser tratados como anexos opcionais ou artefactos
historicos. O modelo a usar no corpo principal do relatorio e
`urbanedge_arquitetura_lakehouse.bpmn`.

Os ficheiros incluem a parte visual BPMNDI (`BPMNDiagram`, `BPMNShape` e
`BPMNEdge`), por isso podem ser abertos em ferramentas compativeis com BPMN
2.0, como Camunda Modeler, bpmn.io ou Bizagi.

## Nivel de Detalhe

O BPMN principal foi desenhado como modelo conceptual alvo para a integracao de
dados, seguindo a logica dos exemplos de BPMN/ETL: mostrar eventos, mensagens,
temporizadores, decisoes, excecoes, reprocessamento, repositorios e
dependencias de dados sem transformar o diagrama numa listagem de codigo.

- eventos de inicio/fim, mensagens e timers;
- service/script tasks para extracao, persistencia, validacao e transformacoes;
- gateways para paralelismo, validacao, decisao, fallback e retry;
- data stores conceptuais para dados brutos, dados limpos, modelos de negocio
  e quarentena/evidencia;
- associacoes para mostrar que uma tarefa le/escreve um repositorio;
- lane propria de excecoes com quarentena, notificacao, backoff e decisao de reprocessamento.

O desenho fica concentrado num unico ficheiro BPMN para evitar ficheiros
redundantes. No canvas principal, os subprocessos ficam colapsados/expansiveis
para manter a visao end-to-end legivel. O modelo usa cinco pistas funcionais:
Sincronizacao de Sistemas, Captura de Eventos, Qualidade e Normalizacao,
Inteligencia de Negocio e Previsao, e Auditoria e Conformidade. O streaming tem
um inicio proprio, independente do lote agendado; ambos se encontram quando a
captura continua envia o sinal de micro-lote pronto, permitindo que o fluxo
analitico avance com um periodo de processamento consistente. Se o sinal nao
chegar dentro do tempo definido, o fluxo segue para auditoria.

Os detalhes existem dentro de cada subprocesso e tambem aparecem em folhas BPMN
proprias no mesmo ficheiro:

- Qualidade: fixacao do periodo, validacoes de esquema, completude, chaves,
  volumes, variacao anomalas, severidade e relatorio de qualidade;
- Silver: selecao por periodo/watermark, separacao de dados tardios,
  resolucao de identidades mestre, regras de privacidade, tratamento por
  dominio, deduplicacao, esquema canonico e reconciliacao com dados brutos;
- Gold/analitica: definicao do grao analitico, confirmacao de requisitos,
  dimensoes conformes, factos de vendas/stock/digital, metricas de tendencia,
  previsao com backtest, comparacao com publicação anterior e publicacao controlada;
- Auditoria: quarentena por camada, registo de perfil, linhagem e evidencia,
  classificacao de severidade/impacto, analise humana e decisao de
  reprocessamento ou escalamento;
- Recalculo: identificacao do impacto, congelamento da implementação atual, escolha
  de snapshot estavel, recalculo parcial ou total, testes de regressao,
  promocao da correção ou rollback/escalamento.

O processo termina quando os modelos de negocio ficam disponiveis na ultima
camada analitica. Nao existe tarefa ativa de refresh de dashboard, porque a
exploracao BI e assumida como schema-on-read sobre os modelos publicados.

Para regenerar os diagramas principais:

```bash
python3 docs/bpmn/build_bpmn.py
```
