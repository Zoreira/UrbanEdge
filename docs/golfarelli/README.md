# Modelo Dimensional em Estilo Golfarelli/DFM

Esta pasta descreve o modelo dimensional Gold do UrbanEdge usando uma notacao
conceptual inspirada no Dimensional Fact Model de Golfarelli, Maio e Rizzi.

Ficheiros:

- `urbanedge_dfm.yaml`: fonte textual do modelo, facil de versionar.
- `urbanedge_dfm.mmd`: representação Mermaid para visualizar a constelacao de factos.
- `build_dfm.py`: gera os diagramas SVG com layout deterministico.
- `dot/`: resumos conceptuais auxiliares, mantidos apenas como fonte textual.
- `svg/`: SVGs gerados para abrir no browser.
- `index.html`: pagina estatica que apresenta os SVGs, um por facto.

Nota: DFM/Golfarelli nao tem um formato XML universal tao padronizado como
BPMN 2.0. Em projetos reais e trabalhos academicos e comum desenhar DFM com
diagrams.net/draw.io, yEd, Visio, Lucidchart, PowerPoint, Graphviz/DOT ou SVG
manual. Por isso, o projeto usa YAML como artefacto conceptual principal e
SVG controlado para apresentacao web. O layout evita a sobreposicao produzida
por motores automaticos e aproxima-se da notacao DFM classica: facto central,
medidas numericas separadas, atributos dimensionais em circulos e descritores
em texto tracejado.

## Notacao Usada

- Facto: retangulo central que representa o processo analitico.
- Medidas: caixa de medidas ligada ao facto.
- Atributos dimensionais filtraveis/agregaveis: circulos. Representam niveis
  pelos quais o facto pode ser agregado ou analisado.
- Atributos apenas descritivos/nominais: caixas ligadas por linha tracejada,
  sem circulo. Servem para caracterizar um nivel dimensional, mas nao definem
  uma hierarquia de agregacao.
- Hierarquias: caminhos de agregacao entre circulos. No tempo, o nivel atomico
  e a data completa existente no facto (`sale_date`, `order_date`, `event_date`,
  `post_date`, etc.). O DFM mantem caminhos alternativos quando eles nao formam
  uma unica cadeia natural: `date -> month -> quarter -> year` e
  `date -> week -> year`. A semana nao e simplesmente filha do mes, porque pode
  atravessar meses; por isso nao deve ser forçada num unico caminho descendente.
  Campos como `day_of_week`, `season`, `nome_mes`, `is_weekend` e `is_holiday`
  ficam como descritores quando apenas qualificam a data.
- Grao: nivel minimo de detalhe de cada facto.

Para regenerar os SVGs:

```bash
python3 docs/golfarelli/build_dfm.py
```
