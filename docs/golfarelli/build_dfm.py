from __future__ import annotations

from dataclasses import dataclass
from html import escape
from pathlib import Path
from textwrap import wrap


ROOT = Path(__file__).resolve().parent
DOT_DIR = ROOT / "dot"
SVG_DIR = ROOT / "svg"

W = 1800
H = 1120
FACT_X = 860
FACT_Y = 430
ATTR_R = 36


@dataclass(frozen=True)
class Point:
    x: float
    y: float


DIMENSIONS = {
    "produto": {
        "title": "Produto",
        "paths": [
            ["sku", "subcategoria", "categoria"],
            ["sku", "marca", "nivel_marca"],
            ["sku", "faixa_preco"],
            ["sku", "nivel_hype"],
            ["sku", "tipo_produto"],
        ],
        "descriptors": {
            "sku": [
                "combinacao_cores",
                "ano_lancamento",
                "preco_retalho",
            ],
        },
    },
    "loja": {
        "title": "Loja",
        "paths": [
            ["loja", "cidade", "regiao", "pais"],
            ["loja", "tipo_canal"],
        ],
        "descriptors": {
            "loja": ["area_m2", "latitude", "longitude"],
        },
    },
    "sentimento": {
        "title": "Sentimento",
        "paths": [
            ["classe_sentimento"],
        ],
        "descriptors": {},
    },
    "modelo": {
        "title": "Modelo de previsao",
        "paths": [
            ["nome_modelo"],
            ["horizonte_dias"],
        ],
        "descriptors": {
            "nome_modelo": ["periodos_sazonais", "pontos_treino"],
        },
    },
}


FACTS = [
    {
        "file": "fact_vendas_diarias",
        "name": "FACTO_VENDAS_DIARIAS",
        "grain": "data_venda x sku x loja",
        "date_attr": "data_venda",
        "measures": [
            "receita",
            "unidades_vendidas",
            "numero_transacoes",
            "desconto_medio",
            "preco_unitario_medio",
            "ticket_medio",
            "margem_bruta_estimada",
            "margem_pct_estimada",
            "pontuacao_media_sentimento",
            "total_mencoes",
            "preco_medio_revenda",
            "premium_revenda_pct_origem",
            "delta_stock_dia",
        ],
        "dimensions": ["tempo", "produto", "loja", "sentimento"],
    },
    {
        "file": "fact_tendencias_produto",
        "name": "FACTO_TENDENCIAS_PRODUTO",
        "grain": "data_venda x sku x loja",
        "date_attr": "data_venda",
        "measures": [
            "receita",
            "unidades_vendidas",
            "numero_transacoes",
            "desconto_medio",
            "ticket_medio",
            "margem_bruta_estimada",
            "margem_pct_estimada",
            "pontuacao_media_sentimento",
            "total_mencoes",
            "envolvimento_medio",
            "publicacoes_influenciadores",
            "alcance_influenciadores",
            "total_visualizacoes",
            "publicacoes_com_ligacao_produto",
            "preco_medio_revenda",
            "premium_maximo_revenda",
            "volatilidade_revenda",
            "indice_interesse_social",
            "premium_revenda_pct",
            "taxa_crescimento_7d",
            "aceleracao_procura",
            "stock_acumulado",
            "stock_critico",
            "velocidade_esgotamento",
        ],
        "dimensions": ["tempo", "produto", "loja", "sentimento"],
    },
    {
        "file": "fact_stock_diario",
        "name": "FACTO_STOCK_DIARIO",
        "grain": "data_stock x sku x loja",
        "date_attr": "data_stock",
        "measures": [
            "stock_estimado",
            "delta_stock_dia",
            "total_entradas",
            "total_saidas",
            "total_devolucoes",
            "numero_movimentos",
            "cobertura_dias",
            "taxa_rotacao",
            "alerta_reabastecimento",
        ],
        "dimensions": ["tempo", "produto", "loja"],
    },
    {
        "file": "fact_social_produto_diario",
        "name": "FACTO_SOCIAL_PRODUTO_DIARIO",
        "grain": "data_publicacao x sku",
        "date_attr": "data_publicacao",
        "measures": [
            "total_mencoes",
            "pontuacao_media_sentimento",
            "envolvimento_medio",
            "taxa_envolvimento_media",
            "total_gostos",
            "total_visualizacoes",
            "publicacoes_influenciadores",
            "alcance_influenciadores",
            "publicacoes_verificadas",
            "publicacoes_com_ligacao_produto",
            "indice_hype",
            "indice_viralidade",
        ],
        "dimensions": ["tempo", "produto", "sentimento"],
    },
    {
        "file": "fact_previsoes_procura",
        "name": "FACTO_PREVISOES_PROCURA",
        "grain": "data_prevista x sku x horizonte_dias",
        "date_attr": "data_prevista",
        "measures": [
            "procura_prevista",
            "procura_prevista_min",
            "procura_prevista_max",
            "desvio_padrao_residuos",
        ],
        "dimensions": ["tempo", "produto", "modelo"],
    },
]


def tempo_dimension(date_attr: str) -> dict:
    return {
        "title": "Tempo",
        "paths": [
            [date_attr, "mes", "trimestre", "ano"],
            [date_attr, "semana", "ano"],
        ],
        "descriptors": {
            date_attr: [
                "chave_data",
                "dia_mes",
                "dia_semana",
                "semana_mes",
                "estacao",
                "fim_de_semana",
                "feriado",
            ],
        },
    }


def dim_for(fact: dict, dim_key: str) -> dict:
    if dim_key == "tempo":
        return tempo_dimension(fact["date_attr"])
    return DIMENSIONS[dim_key]


def tspan(text: str, x: float, y: float, *, line_height: int = 13, max_chars: int = 18) -> str:
    parts = wrap(text, width=max_chars, break_long_words=False) or [text]
    rows = []
    offset = -(len(parts) - 1) * line_height / 2
    for index, part in enumerate(parts):
        rows.append(
            f'<tspan x="{x:.1f}" y="{y + offset + index * line_height:.1f}">{escape(part)}</tspan>'
        )
    return "".join(rows)


def line(a: Point, b: Point, *, klass: str = "line") -> str:
    return (
        f'<line class="{klass}" x1="{a.x:.1f}" y1="{a.y:.1f}" '
        f'x2="{b.x:.1f}" y2="{b.y:.1f}" />'
    )


def boundary_line(a: Point, b: Point, *, klass: str = "line", r1: float = ATTR_R, r2: float = ATTR_R) -> str:
    dx = b.x - a.x
    dy = b.y - a.y
    dist = (dx * dx + dy * dy) ** 0.5 or 1
    start = Point(a.x + dx / dist * r1, a.y + dy / dist * r1)
    end = Point(b.x - dx / dist * r2, b.y - dy / dist * r2)
    return line(start, end, klass=klass)


def polyline(points: list[Point], *, klass: str = "line") -> str:
    coords = " ".join(f"{p.x:.1f},{p.y:.1f}" for p in points)
    return f'<polyline class="{klass}" points="{coords}" />'


def rect(center: Point, w: float, h: float, title: str, subtitle: str | None = None) -> str:
    x = center.x - w / 2
    y = center.y - h / 2
    subtitle_svg = ""
    if subtitle:
        subtitle_svg = f'<text class="small" x="{center.x:.1f}" y="{center.y + 16:.1f}">{escape(subtitle)}</text>'
    return (
        f'<rect class="fact" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="4" />'
        f'<text class="fact-title" x="{center.x:.1f}" y="{center.y - 5:.1f}">{escape(title)}</text>'
        f"{subtitle_svg}"
    )


def circle(center: Point, label: str, *, future: bool = False) -> str:
    klass = "attr future" if future else "attr"
    return (
        f'<circle class="{klass}" cx="{center.x:.1f}" cy="{center.y:.1f}" r="{ATTR_R}" />'
        f'<text class="attr-label" x="{center.x:.1f}" y="{center.y:.1f}">{tspan(label, center.x, center.y, max_chars=13)}</text>'
    )


def descriptor_parts(dim_key: str, anchor: Point, pos: Point, labels: list[str]) -> tuple[str, str]:
    rows = []
    shown = labels[:8]
    for index, item in enumerate(shown):
        rows.append(
            f'<tspan x="{pos.x + 8:.1f}" y="{pos.y + 18 + index * 15:.1f}">{escape(item)}</tspan>'
        )
    if len(labels) > len(shown):
        rows.append(f'<tspan x="{pos.x + 8:.1f}" y="{pos.y + 18 + len(shown) * 15:.1f}">...</tspan>')
    width = max(125, min(210, max(len(item) for item in labels) * 7 + 18))
    height = 30 + min(len(labels), len(shown) + 1) * 15
    if dim_key in {"tempo", "loja"}:
        target = Point(pos.x + width / 2, pos.y + height)
    elif dim_key in {"produto"}:
        target = Point(pos.x + width, pos.y + 18)
    else:
        target = Point(pos.x, pos.y + 18)
    dx = target.x - anchor.x
    dy = target.y - anchor.y
    dist = (dx * dx + dy * dy) ** 0.5 or 1
    start = Point(anchor.x + dx / dist * ATTR_R, anchor.y + dy / dist * ATTR_R)
    connector = line(start, target, klass="dash")
    box = (
        f'<rect class="desc-box" x="{pos.x:.1f}" y="{pos.y:.1f}" width="{width:.1f}" height="{height:.1f}" rx="4" />'
        f'<text class="desc" x="{pos.x + 8:.1f}" y="{pos.y + 18:.1f}">{"".join(rows)}</text>'
    )
    return connector, box


def measure_box(measures: list[str]) -> str:
    x, y, w, h = FACT_X - 305, FACT_Y + 165, 610, 205
    col_w = w / 3
    rows = [f'<rect class="measure-box" x="{x}" y="{y}" width="{w}" height="{h}" rx="4" />']
    rows.append(f'<text class="measure-title" x="{FACT_X}" y="{y + 26}">Medidas</text>')
    for index, measure in enumerate(measures):
        col = index // 8
        row = index % 8
        tx = x + 28 + col * col_w
        ty = y + 42 + row * 17
        rows.append(f'<text class="measure" x="{tx:.1f}" y="{ty:.1f}">{escape(measure)}</text>')
    return "".join(rows)


def dimension_anchor(dim_key: str, fact_dims: list[str]) -> tuple[Point, str]:
    if dim_key == "tempo":
        return Point(575, 285), "left"
    if dim_key == "produto":
        return Point(515, 850), "left"
    if dim_key == "loja":
        return Point(1130, 300), "right"
    if dim_key == "sentimento":
        return Point(FACT_X, 870), "down"
    if dim_key == "modelo":
        return Point(1080, 590), "right"
    return Point(1000, 460), "right"


def child_point(root: Point, direction: str, level: int, branch: float) -> Point:
    if direction == "left":
        return Point(root.x - level * 150, root.y + branch * 92)
    if direction == "right":
        return Point(root.x + level * 150, root.y + branch * 92)
    return Point(root.x + branch * 132, root.y + level * 86)


def label_position(root: Point, direction: str) -> Point:
    if direction == "left":
        return Point(root.x - 4, root.y - 63)
    if direction == "right":
        return Point(root.x + 4, root.y - 63)
    return Point(root.x, root.y + 66)


def descriptor_position(dim_key: str, attr_pos: Point, direction: str) -> Point:
    fixed = {
        "tempo": Point(625, 110),
        "produto": Point(70, 930),
        "loja": Point(1090, 85),
        "sentimento": Point(980, 960),
        "modelo": Point(1240, 632),
    }
    if dim_key in fixed:
        return fixed[dim_key]
    if direction == "left":
        return Point(attr_pos.x - 142, attr_pos.y - 45)
    if direction == "right":
        return Point(attr_pos.x + 56, attr_pos.y - 45)
    return Point(attr_pos.x + 65, attr_pos.y + 18)


def render_dimension(fact: dict, dim_key: str) -> str:
    dim = dim_for(fact, dim_key)
    future = dim.get("future", False)
    root, direction = dimension_anchor(dim_key, fact["dimensions"])
    points: dict[tuple[str, int], Point] = {}
    connectors = []
    nodes_svg = []
    desc_connectors = []
    desc_boxes = []

    title_pos = label_position(root, direction)
    nodes_svg.append(f'<text class="dim-title" x="{title_pos.x:.1f}" y="{title_pos.y:.1f}">{escape(dim["title"])}</text>')

    roots = list(dict.fromkeys(path[0] for path in dim["paths"]))
    for index, root_name in enumerate(roots):
        offset = index - (len(roots) - 1) / 2
        root_pos = child_point(root, direction, 0, offset)
        points[(root_name, -1)] = root_pos
        connectors.append(boundary_line(Point(FACT_X, FACT_Y), root_pos, klass="future-line" if future else "line", r1=128, r2=ATTR_R))
        nodes_svg.append(circle(root_pos, root_name, future=future))

    path_count = len(dim["paths"])
    for path_index, path in enumerate(dim["paths"]):
        branch = path_index - (path_count - 1) / 2
        previous = points[(path[0], -1)]
        for level, attr in enumerate(path[1:], start=1):
            attr_pos = child_point(root, direction, level, branch)
            points[(attr, path_index)] = attr_pos
            connectors.append(boundary_line(previous, attr_pos, klass="future-line" if future else "line"))
            nodes_svg.append(circle(attr_pos, attr, future=future))
            previous = attr_pos

    for attr, descriptors in dim.get("descriptors", {}).items():
        attr_pos = points.get((attr, -1))
        if attr_pos is None:
            matching = [point for (name, _), point in points.items() if name == attr]
            attr_pos = matching[0] if matching else None
        if attr_pos is None:
            continue
        desc_pos = descriptor_position(dim_key, attr_pos, direction)
        desc_line, desc_box = descriptor_parts(dim_key, attr_pos, desc_pos, descriptors)
        desc_connectors.append(desc_line)
        desc_boxes.append(desc_box)

    return "".join(connectors + desc_connectors + nodes_svg + desc_boxes)


def render_dot_summary(fact: dict) -> str:
    lines = [
        "graph DFM_conceptual {",
        '  graph [label="Fonte conceptual auxiliar. A apresentacao formal esta em ../svg.", labelloc=t];',
        '  node [shape=plaintext];',
        f'  fact [label="{fact["name"]}"];',
    ]
    for dim_key in fact["dimensions"]:
        dim = dim_for(fact, dim_key)
        root = dim["paths"][0][0]
        lines.append(f'  fact -- "{root}" [label="{dim["title"]}"];')
    lines.append("}")
    return "\n".join(lines) + "\n"


def render_fact(fact: dict) -> str:
    body = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img">',
        "<style>",
        "text{font-family:Arial,Helvetica,sans-serif;fill:#1f2933}",
        ".title{font-size:20px;font-weight:700;text-anchor:start}",
        ".subtitle{font-size:13px;fill:#52606d;text-anchor:start}",
        ".fact{fill:#f8fbff;stroke:#111827;stroke-width:2.2}",
        ".fact-title{font-size:15px;font-weight:700;text-anchor:middle}",
        ".small{font-size:11px;fill:#52606d;text-anchor:middle}",
        ".attr{fill:#fff;stroke:#111827;stroke-width:1.7}",
        ".future{stroke-dasharray:6 4}",
        ".attr-label{font-size:11px;text-anchor:middle;dominant-baseline:middle}",
        ".dim-title{font-size:13px;font-weight:700;text-anchor:middle}",
        ".desc{font-size:12px;fill:#364152}",
        ".desc-box{fill:#fff;stroke:#cbd5e1;stroke-width:1}",
        ".line{stroke:#111827;stroke-width:1.25;fill:none}",
        ".future-line{stroke:#8a5a12;stroke-width:1.25;stroke-dasharray:6 5;fill:none}",
        ".dash{stroke:#52606d;stroke-width:1;stroke-dasharray:4 4;fill:none}",
        ".measure-box{fill:#fff;stroke:#111827;stroke-width:1.5}",
        ".measure-title{font-size:13px;font-weight:700;text-anchor:middle}",
        ".measure{font-size:10px;fill:#111827}",
        "</style>",
        f'<rect x="0.5" y="0.5" width="{W - 1}" height="{H - 1}" fill="#fff" stroke="#d9e2ec" />',
        f'<text class="title" x="34" y="42">{escape(fact["name"])}</text>',
        f'<text class="subtitle" x="34" y="66">Grao: {escape(fact["grain"])} | atributo temporal atomico: {escape(fact["date_attr"])}</text>',
    ]

    for dim_key in fact["dimensions"]:
        body.append(render_dimension(fact, dim_key))

    body.append(rect(Point(FACT_X, FACT_Y), 260, 92, fact["name"], f'grao: {fact["grain"]}'))
    body.append(line(Point(FACT_X, FACT_Y + 46), Point(FACT_X, FACT_Y + 165), klass="line"))
    body.append(measure_box(fact["measures"]))
    body.append("</svg>")
    return "\n".join(body) + "\n"


def main() -> None:
    DOT_DIR.mkdir(parents=True, exist_ok=True)
    SVG_DIR.mkdir(parents=True, exist_ok=True)
    for fact in FACTS:
        (DOT_DIR / f"{fact['file']}.dot").write_text(render_dot_summary(fact), encoding="utf-8")
        (SVG_DIR / f"{fact['file']}.svg").write_text(render_fact(fact), encoding="utf-8")
        print(f"generated svg/{fact['file']}.svg")


if __name__ == "__main__":
    main()
