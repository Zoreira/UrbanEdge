"""
catalogo.py — Catálogo central de produtos UrbanEdge
=====================================================
Fonte única de verdade para SKUs, preços, pesos de popularidade
e metadados de produto. Importado por todos os scripts de geração
de dados sintéticos (OLTP, resale, social).

Separado num módulo próprio para evitar duplicação — anteriormente
o mesmo dicionário estava copiado em oltp_seed.py, oltp_generator.py
e batch_resale_to_bronze.py.

PRODUTOS_LOJA   → SKUs vendidos fisicamente na UrbanEdge (OLTP)
PRODUTOS_RESALE → SKUs monitorizados nas plataformas de revenda
                  (subconjunto dos produtos vendidos pela loja)
SKUS_SOCIAL     → SKUs mencionados nas redes sociais
                  (produtos vendidos pela loja, para análise acionável)
"""

# ── Produtos vendidos na loja UrbanEdge ───────────────────────────────────────
# Campos: preco (PVP em €), peso (popularidade relativa para sampling),
#         marca, categoria, subcategoria, colorway, ano_lancamento
PRODUTOS_LOJA: dict = {

    # ═══ NEW BALANCE ═══
    "NB550-WHT":  {"preco": 120, "peso": 10, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "White/Green",        "ano": 2022},
    "NB550-GRY":  {"preco": 120, "peso":  9, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Grey/Beige",         "ano": 2022},
    "NB550-NAV":  {"preco": 125, "peso":  7, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Navy/Red",           "ano": 2023},
    "NB574-NVY":  {"preco":  95, "peso":  6, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Navy",               "ano": 2021},
    "NB574-GRN":  {"preco":  95, "peso":  5, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Forest Green",       "ano": 2021},
    "NB327-MSH":  {"preco": 110, "peso":  7, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Mushroom",           "ano": 2022},
    "NB327-BLK":  {"preco": 110, "peso":  6, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Black/White",        "ano": 2022},
    "NB2002-BG":  {"preco": 130, "peso":  8, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Beige",              "ano": 2023},
    "NB2002-GRN": {"preco": 135, "peso":  6, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Rain Cloud",         "ano": 2023},
    "NB2002-WHT": {"preco": 130, "peso":  7, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "White Silver",       "ano": 2023},
    "NB1906-GRY": {"preco": 150, "peso":  5, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Grey",               "ano": 2023},
    "NB1906-SLV": {"preco": 160, "peso":  4, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Silver Metallic",    "ano": 2024},
    "NB9060-BLK": {"preco": 145, "peso":  6, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Black Gum",          "ano": 2023},
    "NB9060-SLT": {"preco": 145, "peso":  5, "marca": "New Balance", "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Slate Blue",         "ano": 2024},

    # ═══ AIR JORDAN ═══
    "AJ1-CHI":    {"preco": 180, "peso": 10, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Chicago",            "ano": 2022},
    "AJ1-BRD":    {"preco": 175, "peso":  9, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Bred",               "ano": 2022},
    "AJ1-UNC":    {"preco": 185, "peso":  8, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "UNC",                "ano": 2023},
    "AJ1-MOC":    {"preco": 170, "peso":  7, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Mocha",              "ano": 2023},
    "AJ1-LGHT":   {"preco": 130, "peso":  6, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Light Smoke Grey",   "ano": 2022},
    "AJ4-WHT":    {"preco": 210, "peso":  7, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "White Cement",       "ano": 2023},
    "AJ4-BLK":    {"preco": 210, "peso":  7, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Black Cat",          "ano": 2023},
    "AJ4-PINE":   {"preco": 220, "peso":  6, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Pine Green",         "ano": 2024},
    "AJ11-CLG":   {"preco": 250, "peso":  5, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Concord",            "ano": 2023},
    "AJ3-FIRE":   {"preco": 200, "peso":  6, "marca": "Jordan",      "categoria": "sneakers", "subcategoria": "basketball",  "colorway": "Fire Red",           "ano": 2022},

    # ═══ YEEZY ═══
    "YZY-350-ZBR":{"preco": 220, "peso":  9, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Zebra",              "ano": 2022},
    "YZY-350-CRM":{"preco": 210, "peso":  7, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Cream",              "ano": 2022},
    "YZY-350-BLK":{"preco": 230, "peso":  8, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Carbon",             "ano": 2023},
    "YZY-500-BLB":{"preco": 200, "peso":  5, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Blush",              "ano": 2022},
    "YZY-500-UTL":{"preco": 210, "peso":  5, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Utility Black",      "ano": 2022},
    "YZY-700-MG": {"preco": 300, "peso":  4, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Mauve",              "ano": 2023},
    "YZY-700-WV3":{"preco": 290, "peso":  4, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Azael",              "ano": 2023},
    "YZY-FOAM-MX":{"preco":  90, "peso":  3, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "MX Cream Clay",      "ano": 2022},
    "YZY-SLIDE":  {"preco":  60, "peso":  5, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Pure",               "ano": 2022},

    # ═══ NIKE SB / DUNK ═══
    "SB-DUNK-PGN":{"preco": 300, "peso":  3, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "skate",       "colorway": "Pigeon",             "ano": 2021},
    "SB-DUNK-JAD":{"preco": 110, "peso":  7, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "skate",       "colorway": "Jade",               "ano": 2023},
    "SB-DUNK-PRO":{"preco": 110, "peso":  8, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "skate",       "colorway": "Classic",            "ano": 2023},
    "DUNK-PND-PR":{"preco": 115, "peso": 10, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Panda",              "ano": 2022},
    "DUNK-UNC":   {"preco": 120, "peso":  8, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "UNC",                "ano": 2022},
    "DUNK-TRF-GN":{"preco": 120, "peso":  6, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Trefoil Green",      "ano": 2023},
    "AF1-WHT":    {"preco": 100, "peso": 10, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "White",              "ano": 2022},
    "AF1-BLK":    {"preco": 100, "peso":  9, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Black",              "ano": 2022},
    "AM90-GRY":   {"preco": 130, "peso":  7, "marca": "Nike",        "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Smoke Grey",         "ano": 2023},

    # ═══ ADIDAS ═══
    "SAMBA-WHT":  {"preco": 100, "peso": 11, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "White/Black",        "ano": 2023},
    "SAMBA-BLK":  {"preco": 100, "peso": 10, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Black/White",        "ano": 2023},
    "SAMBA-GUM":  {"preco": 110, "peso":  8, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Gum Sole",           "ano": 2023},
    "GAZELLE-GRN":{"preco":  95, "peso":  7, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Indoor Green",       "ano": 2023},
    "GAZELLE-BLU":{"preco":  95, "peso":  6, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Indoor Blue",        "ano": 2023},
    "SPZL-MKH":   {"preco": 130, "peso":  4, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Maroon Khaki",       "ano": 2022},
    "CAMPUS-WHT": {"preco": 100, "peso":  8, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "White",              "ano": 2023},
    "CAMPUS-BLK": {"preco": 100, "peso":  7, "marca": "Adidas",      "categoria": "sneakers", "subcategoria": "lifestyle",   "colorway": "Black",              "ano": 2023},

    # ═══ OUTRAS SNEAKERS ═══
    "ASICS-GEL9": {"preco": 150, "peso":  6, "marca": "ASICS",       "categoria": "sneakers", "subcategoria": "running",     "colorway": "Grey Cream",         "ano": 2023},
    "ASICS-NIMB": {"preco": 140, "peso":  5, "marca": "ASICS",       "categoria": "sneakers", "subcategoria": "running",     "colorway": "Midnight",           "ano": 2023},
    "ONCLOUD-7":  {"preco": 170, "peso":  5, "marca": "On",          "categoria": "sneakers", "subcategoria": "running",     "colorway": "Undyed White",       "ano": 2023},
    "HOKA-CLF3":  {"preco": 155, "peso":  5, "marca": "Hoka",        "categoria": "sneakers", "subcategoria": "running",     "colorway": "Nimbus Cloud",       "ano": 2023},
    "HOKA-BNB3":  {"preco": 175, "peso":  4, "marca": "Hoka",        "categoria": "sneakers", "subcategoria": "running",     "colorway": "Black",              "ano": 2023},
    "SALOMON-XT6":{"preco": 150, "peso":  5, "marca": "Salomon",     "categoria": "sneakers", "subcategoria": "trail",       "colorway": "Black",              "ano": 2022},
    "SALOMON-XT4":{"preco": 135, "peso":  4, "marca": "Salomon",     "categoria": "sneakers", "subcategoria": "trail",       "colorway": "Vanilla",            "ano": 2023},

    # ═══ SUPREME ═══
    "SUP-BOX-S":  {"preco":  60, "peso":  6, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "White S",            "ano": 2023},
    "SUP-BOX-M":  {"preco":  60, "peso":  9, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "White M",            "ano": 2023},
    "SUP-BOX-L":  {"preco":  60, "peso":  8, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "White L",            "ano": 2023},
    "SUP-BOX-XL": {"preco":  60, "peso":  5, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "White XL",           "ano": 2023},
    "SUP-HDE-BLK":{"preco": 168, "peso":  5, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "hoodie",      "colorway": "Black M",            "ano": 2023},
    "SUP-HDE-RED":{"preco": 168, "peso":  4, "marca": "Supreme",     "categoria": "apparel",  "subcategoria": "hoodie",      "colorway": "Red L",              "ano": 2023},
    "SUP-CAP-RED":{"preco":  48, "peso":  7, "marca": "Supreme",     "categoria": "acessorios","subcategoria": "cap",         "colorway": "Red",                "ano": 2023},
    "SUP-CAP-BLK":{"preco":  48, "peso":  7, "marca": "Supreme",     "categoria": "acessorios","subcategoria": "cap",         "colorway": "Black",              "ano": 2023},

    # ═══ STONE ISLAND ═══
    "STN-HDE-M":  {"preco": 290, "peso":  4, "marca": "Stone Island","categoria": "apparel",  "subcategoria": "hoodie",      "colorway": "Garment Dyed M",     "ano": 2023},
    "STN-HDE-L":  {"preco": 290, "peso":  4, "marca": "Stone Island","categoria": "apparel",  "subcategoria": "hoodie",      "colorway": "Garment Dyed L",     "ano": 2023},
    "STN-SWEAT-M":{"preco": 250, "peso":  3, "marca": "Stone Island","categoria": "apparel",  "subcategoria": "sweatshirt",  "colorway": "Patch Crew M",       "ano": 2023},
    "STN-JKT-M":  {"preco": 550, "peso":  2, "marca": "Stone Island","categoria": "outerwear","subcategoria": "jacket",      "colorway": "Nylon Metal M",      "ano": 2023},

    # ═══ OFF-WHITE ═══
    "OW-TEE-M":   {"preco": 200, "peso":  5, "marca": "Off-White",   "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "Diag Arrow M",       "ano": 2023},
    "OW-TEE-L":   {"preco": 200, "peso":  4, "marca": "Off-White",   "categoria": "apparel",  "subcategoria": "tshirt",      "colorway": "Diag Arrow L",       "ano": 2023},
    "OW-HDE-M":   {"preco": 350, "peso":  3, "marca": "Off-White",   "categoria": "apparel",  "subcategoria": "hoodie",      "colorway": "Quote M",            "ano": 2023},

    # ═══ OUTROS APPAREL / ACESSÓRIOS ═══
    "CARH-BEA-M": {"preco":  35, "peso": 10, "marca": "Carhartt",    "categoria": "acessorios","subcategoria": "beanie",      "colorway": "Black",              "ano": 2022},
    "CARH-BEA-L": {"preco":  35, "peso":  9, "marca": "Carhartt",    "categoria": "acessorios","subcategoria": "beanie",      "colorway": "Brown",              "ano": 2022},
    "CARH-JKT-M": {"preco": 180, "peso":  5, "marca": "Carhartt",    "categoria": "outerwear","subcategoria": "jacket",      "colorway": "Active M",           "ano": 2022},
    "KITH-CRW-M": {"preco": 180, "peso":  4, "marca": "Kith",        "categoria": "apparel",  "subcategoria": "sweatshirt",  "colorway": "Williams III M",     "ano": 2023},
    "PALM-SHRT-M":{"preco": 120, "peso":  5, "marca": "Palm Angels", "categoria": "apparel",  "subcategoria": "shorts",      "colorway": "Racing Track M",     "ano": 2023},
    "AMI-PLY-M":  {"preco": 150, "peso":  4, "marca": "AMI Paris",   "categoria": "apparel",  "subcategoria": "polo",        "colorway": "de Coeur M",         "ano": 2023},
    "CULT-SCK":   {"preco":  25, "peso": 11, "marca": "Carhartt",    "categoria": "acessorios","subcategoria": "socks",       "colorway": "3-pack",             "ano": 2022},
    "ISSEY-BAG":  {"preco": 280, "peso":  3, "marca": "Issey Miyake","categoria": "acessorios","subcategoria": "bag",         "colorway": "Pleats",             "ano": 2023},

    # ═══ OUTERWEAR ═══
    "ARC-GTX-S":  {"preco": 640, "peso":  2, "marca": "Arc'teryx",   "categoria": "outerwear","subcategoria": "hardshell",   "colorway": "Beta GTX S",         "ano": 2023},
    "ARC-GTX-M":  {"preco": 650, "peso":  3, "marca": "Arc'teryx",   "categoria": "outerwear","subcategoria": "hardshell",   "colorway": "Beta GTX M",         "ano": 2023},
    "ARC-GTX-L":  {"preco": 650, "peso":  3, "marca": "Arc'teryx",   "categoria": "outerwear","subcategoria": "hardshell",   "colorway": "Beta GTX L",         "ano": 2023},
    "ARC-ATM-M":  {"preco": 380, "peso":  3, "marca": "Arc'teryx",   "categoria": "outerwear","subcategoria": "insulated",   "colorway": "Atom LT M",          "ano": 2023},
    "NF-MCM-M":   {"preco": 280, "peso":  4, "marca": "The North Face","categoria":"outerwear","subcategoria": "parka",       "colorway": "McMurdo M",          "ano": 2022},
    "MARM-THN-M": {"preco": 320, "peso":  3, "marca": "Marmot",      "categoria": "outerwear","subcategoria": "insulated",   "colorway": "Thindown M",         "ano": 2022},
}

# ── Produtos monitorizados nas plataformas de resale ──────────────────────────
# Superconjunto: inclui tudo da loja + drops exclusivos/collabs que a loja não tem.
# premium_min/max: multiplicador sobre o retail price (1.0 = sem premium)
PRODUTOS_RESALE: dict = {
    # Tudo da loja (subset com preço de revenda)
    "NB550-WHT":   {"retail": 120, "pmin": 1.1, "pmax": 2.2, "marca": "New Balance", "categoria": "sneakers"},
    "NB550-GRY":   {"retail": 120, "pmin": 1.1, "pmax": 2.0, "marca": "New Balance", "categoria": "sneakers"},
    "NB550-NAV":   {"retail": 125, "pmin": 1.0, "pmax": 1.8, "marca": "New Balance", "categoria": "sneakers"},
    "NB2002-BG":   {"retail": 130, "pmin": 1.1, "pmax": 2.0, "marca": "New Balance", "categoria": "sneakers"},
    "NB2002-GRN":  {"retail": 135, "pmin": 1.0, "pmax": 1.7, "marca": "New Balance", "categoria": "sneakers"},
    "NB1906-SLV":  {"retail": 160, "pmin": 1.1, "pmax": 2.5, "marca": "New Balance", "categoria": "sneakers"},
    "NB9060-BLK":  {"retail": 145, "pmin": 1.0, "pmax": 1.6, "marca": "New Balance", "categoria": "sneakers"},
    "AJ1-CHI":     {"retail": 180, "pmin": 2.0, "pmax": 5.0, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ1-BRD":     {"retail": 175, "pmin": 1.8, "pmax": 4.5, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ1-UNC":     {"retail": 185, "pmin": 1.5, "pmax": 3.5, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ4-WHT":     {"retail": 210, "pmin": 1.5, "pmax": 4.0, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ4-BLK":     {"retail": 210, "pmin": 1.4, "pmax": 3.5, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ4-PINE":    {"retail": 220, "pmin": 1.3, "pmax": 3.0, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ11-CLG":    {"retail": 250, "pmin": 1.5, "pmax": 4.0, "marca": "Jordan",      "categoria": "sneakers"},
    "AJ3-FIRE":    {"retail": 200, "pmin": 1.3, "pmax": 3.0, "marca": "Jordan",      "categoria": "sneakers"},
    "YZY-350-ZBR": {"retail": 220, "pmin": 1.5, "pmax": 3.5, "marca": "Adidas",      "categoria": "sneakers"},
    "YZY-350-CRM": {"retail": 210, "pmin": 1.2, "pmax": 2.5, "marca": "Adidas",      "categoria": "sneakers"},
    "YZY-350-BLK": {"retail": 230, "pmin": 1.4, "pmax": 3.0, "marca": "Adidas",      "categoria": "sneakers"},
    "YZY-700-MG":  {"retail": 300, "pmin": 1.0, "pmax": 2.0, "marca": "Adidas",      "categoria": "sneakers"},
    "SB-DUNK-PGN": {"retail": 300, "pmin": 2.0, "pmax": 6.0, "marca": "Nike",        "categoria": "sneakers"},
    "DUNK-PND-PR": {"retail": 115, "pmin": 1.3, "pmax": 2.5, "marca": "Nike",        "categoria": "sneakers"},
    "DUNK-UNC":    {"retail": 120, "pmin": 1.2, "pmax": 2.2, "marca": "Nike",        "categoria": "sneakers"},
    "AF1-WHT":     {"retail": 100, "pmin": 1.0, "pmax": 1.5, "marca": "Nike",        "categoria": "sneakers"},
    "SAMBA-WHT":   {"retail": 100, "pmin": 1.3, "pmax": 3.0, "marca": "Adidas",      "categoria": "sneakers"},
    "SAMBA-BLK":   {"retail": 100, "pmin": 1.2, "pmax": 2.5, "marca": "Adidas",      "categoria": "sneakers"},
    "SAMBA-GUM":   {"retail": 110, "pmin": 1.1, "pmax": 2.0, "marca": "Adidas",      "categoria": "sneakers"},
    "CAMPUS-WHT":  {"retail": 100, "pmin": 1.0, "pmax": 1.8, "marca": "Adidas",      "categoria": "sneakers"},
    "ASICS-GEL9":  {"retail": 150, "pmin": 1.0, "pmax": 2.0, "marca": "ASICS",       "categoria": "sneakers"},
    "SALOMON-XT6": {"retail": 150, "pmin": 1.1, "pmax": 2.5, "marca": "Salomon",     "categoria": "sneakers"},
    "SUP-BOX-M":   {"retail":  60, "pmin": 2.0, "pmax": 8.0, "marca": "Supreme",     "categoria": "apparel"},
    "SUP-BOX-L":   {"retail":  60, "pmin": 2.0, "pmax": 7.0, "marca": "Supreme",     "categoria": "apparel"},
    "SUP-HDE-BLK": {"retail": 168, "pmin": 1.5, "pmax": 5.0, "marca": "Supreme",     "categoria": "apparel"},
    "STN-HDE-M":   {"retail": 290, "pmin": 1.2, "pmax": 2.5, "marca": "Stone Island","categoria": "apparel"},
    "OW-TEE-M":    {"retail": 200, "pmin": 1.3, "pmax": 3.5, "marca": "Off-White",   "categoria": "apparel"},
    "OW-HDE-M":    {"retail": 350, "pmin": 1.2, "pmax": 3.0, "marca": "Off-White",   "categoria": "apparel"},
    "ARC-GTX-M":   {"retail": 650, "pmin": 1.0, "pmax": 1.5, "marca": "Arc'teryx",   "categoria": "outerwear"},
    "KITH-CRW-M":  {"retail": 180, "pmin": 1.1, "pmax": 2.0, "marca": "Kith",        "categoria": "apparel"},

    # Exclusivos/collabs que a loja NÃO vende mas que estão no mercado resale
    "AJ1-TRAVIS":  {"retail": 150, "pmin": 4.0, "pmax":12.0, "marca": "Jordan",      "categoria": "sneakers"},   # Travis Scott AJ1 Low OG
    "AJ4-UNION":   {"retail": 250, "pmin": 3.0, "pmax": 8.0, "marca": "Jordan",      "categoria": "sneakers"},   # Union LA AJ4
    "DUNK-SB-HUF": {"retail": 110, "pmin": 3.0, "pmax": 7.0, "marca": "Nike",        "categoria": "sneakers"},   # HUF x SB Dunk
    "DUNK-OFF-5":  {"retail": 180, "pmin": 5.0, "pmax":15.0, "marca": "Nike",        "categoria": "sneakers"},   # Off-White x Dunk Low 50
    "YZY-GAP-BLU": {"retail":  80, "pmin": 2.0, "pmax": 5.0, "marca": "Adidas",      "categoria": "apparel"},    # Yeezy Gap Engineered by Balenciaga
    "NB-JJJ-992":  {"retail": 200, "pmin": 2.0, "pmax": 4.5, "marca": "New Balance", "categoria": "sneakers"},   # Joe Freshgoods NB 992
    "NB-AIMÉ-550": {"retail": 120, "pmin": 3.0, "pmax": 6.0, "marca": "New Balance", "categoria": "sneakers"},   # Aimé Leon Dore NB 550
    "SUP-NORTH-M": {"retail": 220, "pmin": 2.5, "pmax": 6.0, "marca": "Supreme",     "categoria": "outerwear"},  # Supreme x The North Face
    "PALACE-TRI-M":{"retail":  80, "pmin": 2.0, "pmax": 5.0, "marca": "Palace",      "categoria": "apparel"},    # Palace Tri-Ferg Tee
    "BAPE-STA-WHT":{"retail": 180, "pmin": 1.5, "pmax": 4.0, "marca": "BAPE",        "categoria": "sneakers"},   # BAPE STA Low White
    "BAPE-STA-BLK":{"retail": 180, "pmin": 1.5, "pmax": 3.5, "marca": "BAPE",        "categoria": "sneakers"},   # BAPE STA Low Black
    "STUSSY-8BL-M":{"retail":  55, "pmin": 2.0, "pmax": 5.0, "marca": "Stüssy",      "categoria": "apparel"},    # Stüssy 8 Ball Tee
    "CDG-HEART-M": {"retail": 120, "pmin": 1.5, "pmax": 3.0, "marca": "CDG Play",    "categoria": "apparel"},    # Comme des Garçons Play Heart Tee
    "RHUDE-SHRT-M":{"retail": 280, "pmin": 1.2, "pmax": 2.5, "marca": "Rhude",       "categoria": "apparel"},    # Rhude Mclaren Short
    "AJ1-RET-BLU": {"retail": 180, "pmin": 1.8, "pmax": 4.0, "marca": "Jordan",      "categoria": "sneakers"},   # AJ1 Retro High OG Royal Blue
    "AJ6-CARMINE": {"retail": 200, "pmin": 1.5, "pmax": 3.5, "marca": "Jordan",      "categoria": "sneakers"},   # AJ6 Carmine
    "ASICS-GEL1": {"retail": 120, "pmin": 1.2, "pmax": 2.8, "marca": "ASICS",        "categoria": "sneakers"},   # Gel-1130
    "NB-RC-30":   {"retail": 140, "pmin": 1.1, "pmax": 2.2, "marca": "New Balance",  "categoria": "sneakers"},   # RC-30
    "VANS-SK8-BLK":{"retail":  75, "pmin": 1.0, "pmax": 1.8, "marca": "Vans",        "categoria": "sneakers"},   # Vans Sk8-Hi Black
    "CONVERSE-70": {"retail":  90, "pmin": 1.0, "pmax": 1.6, "marca": "Converse",    "categoria": "sneakers"},   # Chuck 70 OX White
}

# Para este projeto, o resale representa produtos vendidos pela UrbanEdge que
# também são acompanhados no mercado secundário. Mantemos 57 SKUs monitorizados,
# mas sempre como subconjunto do catálogo da loja.
_RESALE_SKUS_ALVO = 57
PRODUTOS_RESALE = {sku: info for sku, info in PRODUTOS_RESALE.items() if sku in PRODUTOS_LOJA}
for sku, info in PRODUTOS_LOJA.items():
    if len(PRODUTOS_RESALE) >= _RESALE_SKUS_ALVO:
        break
    if sku in PRODUTOS_RESALE:
        continue
    preco = info["preco"]
    pmax = 2.4 if info["marca"] in {"Jordan", "Supreme", "Off-White", "Adidas"} else 1.8
    PRODUTOS_RESALE[sku] = {
        "retail": preco,
        "pmin": 1.0,
        "pmax": pmax,
        "marca": info["marca"],
        "categoria": info["categoria"],
    }

# ── SKUs mencionados nas redes sociais ────────────────────────────────────────
# Listening social limitado aos produtos vendidos pela loja. Isto mantém o
# objetivo analítico focado em procura, stock e tendências acionáveis.
SKUS_SOCIAL: list = list(PRODUTOS_LOJA.keys())

# ── Helpers ───────────────────────────────────────────────────────────────────
SKUS_LOJA   = list(PRODUTOS_LOJA.keys())
PESOS_LOJA  = [PRODUTOS_LOJA[s]["peso"] for s in SKUS_LOJA]
SKUS_RESALE = list(PRODUTOS_RESALE.keys())
SKUS_MESTRE = sorted(set(SKUS_LOJA) | set(SKUS_RESALE))

TAMANHOS_CALCADO  = ["36", "37", "38", "39", "40", "41", "42", "43", "44", "45", "46"]
TAMANHOS_APPAREL  = ["XS", "S", "M", "L", "XL", "XXL"]
PLATAFORMAS_RESALE = ["stockx", "goat", "grailed", "depop", "vestiaire"]
PLATAFORMAS_SOCIAL = ["instagram", "tiktok", "twitter", "reddit", "youtube"]

def indice_mestre_sku(sku: str) -> int:
    """Indice estavel usado para gerar IDs sintéticos entre fontes."""
    return SKUS_MESTRE.index(sku) + 10000

def erp_product_id(sku: str) -> str:
    """ID do produto no ERP/lojas fisicas."""
    return str(indice_mestre_sku(sku))

def ecommerce_sku(sku: str) -> str:
    """ID do produto no sistema de e-commerce."""
    return f"WEB-{sku}"

def barcode_sku(sku: str) -> str:
    """Codigo de barras sintético usado como identificador externo."""
    return f"560{indice_mestre_sku(sku):09d}"

def resale_external_id(sku: str) -> str:
    """ID do produto nas APIs de mercado secundario."""
    return f"RSL-{sku}"

def tamanhos_para_sku(sku: str) -> list:
    """Devolve lista de tamanhos adequada à categoria do produto."""
    info = PRODUTOS_LOJA.get(sku) or PRODUTOS_RESALE.get(sku, {})
    cat  = info.get("categoria", "sneakers")
    return TAMANHOS_CALCADO if cat == "sneakers" else TAMANHOS_APPAREL
