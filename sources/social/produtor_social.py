"""
sources/social/produtor_social.py
========================================================================
Publica posts de redes sociais sintéticos no Kafka em tempo real.
Tópico: urbanedge.social.posts

  - Os posts já NÃO incluem sku_mencionado — isso é inferido pelo modelo
    na Silver através de keyword matching no texto
  - Cada post tem: plataforma, texto (linguagem natural), user_followers,
    likes, shares, comments, saves, views, is_influencer, is_verified,
    pais_utilizador, lingua
  - O texto menciona o produto pelo nome real (ex: "Adidas Samba", 
    "Jordan 1 Chicago") não pelo SKU interno
  - Classificação de sentimento é feita na Silver pelo modelo ML,
    não gerada aqui — aqui geramos apenas o texto bruto
"""

import json, os, random, sys, time
from datetime import datetime, timezone
from kafka import KafkaProducer

sys.path.insert(0, "/app")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../..", "lakehouse", "common"))
from catalogo import PRODUTOS_LOJA, PRODUTOS_RESALE

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC_SOCIAL = os.getenv("TOPIC_SOCIAL", "urbanedge.social.posts")

# Mapeamento SKU → nomes que aparecem nas redes sociais
SKU_ALIASES = {
    "NB550-WHT":   ["New Balance 550", "NB 550", "550 white", "New Balance 550 white"],
    "NB550-GRY":   ["New Balance 550 grey", "NB 550 grey", "550 beige"],
    "NB550-NAV":   ["New Balance 550 navy", "NB 550 navy"],
    "NB574-NVY":   ["New Balance 574", "NB 574 navy"],
    "NB574-GRN":   ["New Balance 574 green", "NB 574"],
    "NB327-MSH":   ["New Balance 327", "NB 327 mushroom"],
    "NB327-BLK":   ["New Balance 327 black", "NB 327"],
    "NB2002-BG":   ["New Balance 2002R", "2002R beige", "NB 2002"],
    "NB2002-GRN":  ["New Balance 2002R green", "2002R rain cloud"],
    "NB2002-WHT":  ["New Balance 2002R white", "2002R white silver"],
    "NB1906-GRY":  ["New Balance 1906", "1906R grey"],
    "NB1906-SLV":  ["New Balance 1906 silver", "1906R metallic"],
    "NB9060-BLK":  ["New Balance 9060", "9060 black gum", "NB 9060"],
    "NB9060-SLT":  ["New Balance 9060 slate", "9060 blue"],
    "AJ1-CHI":     ["Air Jordan 1 Chicago", "Jordan 1 Chicago", "AJ1 Chicago", "Chicago 1s"],
    "AJ1-BRD":     ["Air Jordan 1 Bred", "Jordan 1 Bred", "AJ1 Bred", "Bred 1s"],
    "AJ1-UNC":     ["Air Jordan 1 UNC", "Jordan 1 UNC", "UNC 1s"],
    "AJ1-MOC":     ["Air Jordan 1 Mocha", "Jordan 1 Mocha", "AJ1 Mocha"],
    "AJ1-LGHT":    ["Air Jordan 1 Light Smoke", "Jordan 1 Light Smoke Grey"],
    "AJ4-WHT":     ["Air Jordan 4 White Cement", "Jordan 4 White Cement", "AJ4 White Cement"],
    "AJ4-BLK":     ["Air Jordan 4 Black Cat", "Jordan 4 Black Cat", "AJ4 Black Cat"],
    "AJ4-PINE":    ["Air Jordan 4 Pine Green", "Jordan 4 Pine Green", "AJ4 Pine"],
    "AJ11-CLG":    ["Air Jordan 11 Concord", "Jordan 11 Concord", "Concord 11s"],
    "AJ3-FIRE":    ["Air Jordan 3 Fire Red", "Jordan 3 Fire Red", "AJ3 Fire Red"],
    "YZY-350-ZBR": ["Yeezy 350 Zebra", "Adidas Yeezy Zebra", "350 Zebra"],
    "YZY-350-CRM": ["Yeezy 350 Cream", "Adidas Yeezy Cream", "Triple White Yeezy"],
    "YZY-350-BLK": ["Yeezy 350 Carbon", "Yeezy 350 Black", "Carbon Yeezy"],
    "YZY-500-BLB": ["Yeezy 500 Blush", "Adidas Yeezy 500"],
    "YZY-500-UTL": ["Yeezy 500 Utility Black", "Yeezy 500 black"],
    "YZY-700-MG":  ["Yeezy 700 Mauve", "Adidas Yeezy 700"],
    "YZY-700-WV3": ["Yeezy 700 Azael", "Yeezy 700 V3"],
    "YZY-FOAM-MX": ["Yeezy Foam Runner", "Foam Runner", "Yeezy Foam"],
    "YZY-SLIDE":   ["Yeezy Slide", "Adidas Yeezy Slide"],
    "SB-DUNK-PGN": ["Nike SB Dunk Pigeon", "SB Dunk Pigeon", "Pigeon Dunk"],
    "SB-DUNK-JAD": ["Nike SB Dunk Jade", "SB Dunk Jade"],
    "SB-DUNK-PRO": ["Nike SB Dunk Pro", "SB Dunk Classic"],
    "DUNK-PND-PR": ["Nike Dunk Panda", "Dunk Low Panda", "Panda Dunk"],
    "DUNK-UNC":    ["Nike Dunk UNC", "Dunk Low UNC"],
    "DUNK-TRF-GN": ["Nike Dunk Trefoil", "Dunk Low Green"],
    "AF1-WHT":     ["Air Force 1 White", "AF1 White", "Nike Air Force 1"],
    "AF1-BLK":     ["Air Force 1 Black", "AF1 Black"],
    "AM90-GRY":    ["Air Max 90 Smoke Grey", "Air Max 90 grey", "AM90 grey"],
    "SAMBA-WHT":   ["Adidas Samba White", "Samba OG white", "Samba white"],
    "SAMBA-BLK":   ["Adidas Samba Black", "Samba OG black", "Samba black"],
    "SAMBA-GUM":   ["Adidas Samba Gum", "Samba gum sole"],
    "GAZELLE-GRN": ["Adidas Gazelle Green", "Gazelle Indoor Green"],
    "GAZELLE-BLU": ["Adidas Gazelle Blue", "Gazelle Indoor Blue"],
    "SPZL-MKH":    ["Adidas Spezial", "SPZL maroon"],
    "CAMPUS-WHT":  ["Adidas Campus White", "Campus 00s white"],
    "CAMPUS-BLK":  ["Adidas Campus Black", "Campus 00s black"],
    "ASICS-GEL9":  ["ASICS Gel-Nimbus 9", "Asics grey cream", "Asics Gel"],
    "ASICS-NIMB":  ["ASICS Nimbus Midnight", "Asics running"],
    "ONCLOUD-7":   ["On Cloud 7", "On Running Cloud"],
    "HOKA-CLF3":   ["Hoka Clifton 3", "Hoka Clifton"],
    "HOKA-BNB3":   ["Hoka Bondi 3", "Hoka Bondi black"],
    "SALOMON-XT6": ["Salomon XT-6", "Salomon trail black"],
    "SALOMON-XT4": ["Salomon XT-4", "Salomon vanilla"],
    "SUP-BOX-S":   ["Supreme Box Logo tee", "Supreme tee small"],
    "SUP-BOX-M":   ["Supreme Box Logo", "Supreme tee", "Supreme Box Logo M"],
    "SUP-BOX-L":   ["Supreme Box Logo L", "Supreme tee L"],
    "SUP-BOX-XL":  ["Supreme Box Logo XL", "Supreme XL"],
    "SUP-HDE-BLK": ["Supreme hoodie black", "Supreme black hoodie"],
    "SUP-HDE-RED": ["Supreme hoodie red", "Supreme red hoodie"],
    "SUP-CAP-RED": ["Supreme cap red", "Supreme 5-panel red"],
    "SUP-CAP-BLK": ["Supreme cap black", "Supreme 5-panel"],
    "STN-HDE-M":   ["Stone Island hoodie", "Stone Island garment dyed"],
    "STN-HDE-L":   ["Stone Island hoodie L", "Stone Island"],
    "STN-SWEAT-M": ["Stone Island sweatshirt", "Stone Island crew"],
    "STN-JKT-M":   ["Stone Island jacket", "Stone Island nylon metal"],
    "OW-TEE-M":    ["Off-White tee", "Off White diagonal", "Off-White M"],
    "OW-TEE-L":    ["Off-White tee L", "Off White L"],
    "OW-HDE-M":    ["Off-White hoodie", "Off White quote hoodie"],
    "CARH-BEA-M":  ["Carhartt beanie", "Carhartt watch hat black"],
    "CARH-BEA-L":  ["Carhartt beanie brown", "Carhartt hat"],
    "CARH-JKT-M":  ["Carhartt jacket", "Carhartt Active jacket"],
    "KITH-CRW-M":  ["Kith Williams crewneck", "Kith crew"],
    "PALM-SHRT-M": ["Palm Angels shorts", "Palm Angels racing"],
    "AMI-PLY-M":   ["AMI Paris polo", "AMI de Coeur polo"],
    "CULT-SCK":    ["Carhartt socks", "Carhartt 3-pack"],
    "ISSEY-BAG":   ["Issey Miyake bag", "Pleats Please bag"],
    "ARC-GTX-S":   ["Arc'teryx Beta GTX", "Arcteryx hardshell S"],
    "ARC-GTX-M":   ["Arc'teryx Beta GTX M", "Arcteryx jacket"],
    "ARC-GTX-L":   ["Arc'teryx Beta GTX L", "Arcteryx L"],
    "ARC-ATM-M":   ["Arc'teryx Atom LT", "Arcteryx Atom"],
    "NF-MCM-M":    ["North Face McMurdo", "North Face parka"],
    "MARM-THN-M":  ["Marmot Thindown", "Marmot insulated"],
}

# Templates de texto por sentimento (sem mencionar o SKU — o texto menciona o nome)
TEMPLATES_POSITIVO = [
    "Just copped {produto} and they are FIRE 🔥 worth every penny",
    "Finally got my hands on {produto} 😍 been waiting for weeks",
    "{produto} just arrived and the quality is insane",
    "Can't believe how good {produto} looks in person, pics don't do it justice",
    "{produto} is everything I expected and more 🙌",
    "Wearing {produto} today and got so many compliments already",
    "The {produto} hype is REAL, these are incredible",
    "Best purchase of the year — {produto} 💯",
    "{produto} dropped and I immediately copped. No regrets",
    "Obsessed with my new {produto} honestly one of the best pickups",
    "The colorway on these {produto} is absolutely perfect",
    "{produto} > everything else in my rotation rn",
    "These {produto} are built different, the quality is top tier",
]

TEMPLATES_NEUTRO = [
    "Anyone know where to still find {produto} in stock?",
    "Thoughts on {produto}? Worth the retail price?",
    "Just saw someone wearing {produto}, looks decent",
    "{produto} is trending again, interesting",
    "Did anyone else cop {produto}? Curious what sizing is like",
    "Debating between {produto} and something else, can't decide",
    "The {produto} restock is live right now if anyone is looking",
    "{produto} seems to be getting popular lately",
    "Anyone been wearing {produto} for a while? How does it hold up?",
    "Spotted {produto} at the store today",
]

TEMPLATES_NEGATIVO = [
    "{produto} is overhyped imo, not worth the resell price",
    "Disappointed with {produto}, expected better quality for this price",
    "The {produto} trend is dying, moving on",
    "{produto} got ugly fast, already selling mine",
    "Seeing way too many people in {produto} now, lost its appeal",
    "Got {produto} and it's just okay, nothing special",
    "{produto} colorway is not it for me personally",
    "Returning my {produto}, the fit wasn't right",
    "{produto} peaked already, time to sell before the hype dies",
]

HASHTAGS_POR_CATEGORIA = {
    "sneakers": ["#sneakers", "#kicks", "#sneakerhead", "#kicksoftheday", "#sneakernews",
                 "#freshkicks", "#shoegame", "#hypebeast", "#nicekicks", "#kotd"],
    "apparel":  ["#streetwear", "#streetstyle", "#hypebeast", "#fashion", "#ootd",
                 "#mensfashion", "#hype", "#drip", "#fitcheck", "#style"],
    "outerwear":["#outerwear", "#techwear", "#arcteryx", "#gorpcore", "#outdoorstyle",
                 "#jacket", "#streetwear", "#fashion"],
    "acessorios":["#accessories", "#streetwear", "#hype", "#fashion", "#style"],
}

PLATAFORMAS = ["instagram", "tiktok", "twitter", "reddit", "youtube"]
PAISES      = ["PT", "BR", "US", "UK", "ES", "FR", "DE", "IT"]
LINGUAS     = ["pt", "en", "es", "fr"]

def gerar_post() -> dict:
    # Escolhe um SKU aleatório do catálogo
    sku = random.choice(list(SKU_ALIASES.keys()))
    aliases = SKU_ALIASES[sku]
    nome_produto = random.choice(aliases)

    # Escolhe sentimento e template
    sentimento_r = random.random()
    if sentimento_r < 0.60:
        template = random.choice(TEMPLATES_POSITIVO)
        sentimento = "positivo"
    elif sentimento_r < 0.85:
        template = random.choice(TEMPLATES_NEUTRO)
        sentimento = "neutro"
    else:
        template = random.choice(TEMPLATES_NEGATIVO)
        sentimento = "negativo"

    texto = template.format(produto=nome_produto)

    # Metadados do utilizador
    plataforma    = random.choices(PLATAFORMAS, weights=[35, 30, 15, 12, 8])[0]
    is_influencer = random.random() < 0.08
    followers     = random.randint(50_000, 2_000_000) if is_influencer else random.randint(100, 50_000)
    likes         = int(followers * random.uniform(0.02, 0.15)) if is_influencer else random.randint(0, 3_000)
    views         = likes * random.randint(3, 20) if plataforma in ("tiktok", "youtube") else 0
    saves         = int(likes * random.uniform(0.1, 0.4)) if plataforma == "instagram" else 0

    # Hashtags da categoria do produto
    info = PRODUTOS_LOJA.get(sku, PRODUTOS_RESALE.get(sku, {}))
    cat  = info.get("categoria", "sneakers")
    hashtag_pool = HASHTAGS_POR_CATEGORIA.get(cat, HASHTAGS_POR_CATEGORIA["sneakers"])
    hashtags = random.sample(hashtag_pool, k=min(random.randint(2, 5), len(hashtag_pool)))

    lingua = random.choices(LINGUAS, weights=[40, 35, 15, 10])[0]

    # Se língua é PT ou ES, traduz o texto aproximadamente
    if lingua == "pt" and random.random() < 0.5:
        texto = texto.replace("Just copped", "Acabei de comprar")
        texto = texto.replace("worth every penny", "valeu cada cêntimo")
        texto = texto.replace("Finally got", "Finalmente consegui")
        texto = texto.replace("the quality is insane", "a qualidade é incrível")
        texto = texto.replace("Best purchase of the year", "Melhor compra do ano")

    return {
        "post_id":          f"POST-{random.randint(1_000_000, 9_999_999)}",
        "plataforma":       plataforma,
        "timestamp":        datetime.now(timezone.utc).isoformat(),
        # SKU NÃO incluído — será inferido na Silver pelo modelo de matching
        "texto":            texto,
        "nome_produto_mencionado": nome_produto,  # nome real mencionado no texto
        "sku_ground_truth": sku,  # ground truth para validação do modelo (não usado na Silver)
        "hashtags":         hashtags,
        "lingua":           lingua,
        "pais_utilizador":  random.choices(PAISES, weights=[35, 20, 15, 10, 8, 5, 4, 3])[0],
        "likes":            likes,
        "shares":           int(likes * random.uniform(0.05, 0.20)),
        "comments":         int(likes * random.uniform(0.03, 0.12)),
        "saves":            saves,
        "views":            views,
        "user_followers":   followers,
        "is_influencer":    is_influencer,
        "is_verified":      is_influencer and random.random() > 0.3,
        "tem_link_produto": random.random() < 0.12,
    }

def main():
    print(f"[Social Producer] A conectar a {KAFKA_BROKER}...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        retry_backoff_ms=500,
    )
    print(f"[Social Producer] Pronto. {len(SKU_ALIASES)} SKUs com aliases reais.")
    print(f"  Tópico: {TOPIC_SOCIAL}\n")

    while True:
        evento = gerar_post()
        producer.send(TOPIC_SOCIAL, value=evento)
        sku  = evento["sku_ground_truth"]
        txt  = evento["texto"][:60]
        inf  = " [INFLUENCER]" if evento["is_influencer"] else ""
        print(f"[Social] {sku} | {evento['plataforma']}{inf} | {txt}...")
        hora = datetime.now().hour
        intervalo = random.uniform(0.3, 1.5) if hora in range(18, 24) else random.uniform(0.5, 2.5)
        time.sleep(intervalo)

if __name__ == "__main__":
    main()
