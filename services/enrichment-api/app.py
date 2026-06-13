"""
services/enrichment-api/app.py
==============================
Servico REST de enriquecimento analitico UrbanEdge.

Centraliza enriquecimentos que nao pertencem diretamente aos sistemas
operacionais: sentimento, taxas de cambio e clima deterministico.

ENDPOINTS:
  GET  /health        -> estado do servico e capacidades
  POST /predict       -> classificacao de sentimento em batch
  POST /fx/rates      -> taxas FX deterministicas
  POST /weather/daily -> clima diario deterministico por local

PORQUE SERVICO SEPARADO E NAO DENTRO DO SPARK:
  - O Spark Dockerfile não precisa de torch (~2GB)
  - O modelo carrega uma vez, não por cada task Spark
  - Podes escalar / trocar o modelo sem tocar no pipeline
  - O custo fica contido: CPU por defeito no projeto local, GPU opcional
"""

import os
import hashlib
import math
from datetime import date, datetime, timedelta
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

app = FastAPI(title="UrbanEdge Enrichment API", version="1.1")

MODEL_NAME = os.getenv(
    "SENTIMENT_MODEL",
    "cardiffnlp/twitter-roberta-base-sentiment-latest"
)
_clf = None
_device = None


def obter_pipeline_sentimento():
    """Carrega o modelo apenas quando /predict é chamado.

    Isto mantém /health e /fx/rates leves. No bootstrap histórico o pipeline usa
    o sentimento sintético da Bronze, por isso não há motivo para gastar RAM a
    carregar o Transformer logo no arranque do serviço.
    """
    global _clf, _device
    if _clf is None:
        import torch
        from transformers import pipeline

        _device = 0 if torch.cuda.is_available() else -1
        print(f"[Enrichment API] Sentiment device: {'GPU (cuda:0)' if _device == 0 else 'CPU'}")
        print(f"[Enrichment API] A carregar modelo de sentimento: {MODEL_NAME} ...")
        _clf = pipeline(
            "sentiment-analysis",
            model=MODEL_NAME,
            device=_device,
            max_length=128,
            truncation=True,
        )
        print("[Enrichment API] Modelo de sentimento pronto.")
    return _clf, _device


def descarregar_pipeline_sentimento() -> bool:
    """Liberta o modelo de sentimento da memória do processo FastAPI."""
    global _clf, _device
    if _clf is None:
        return False

    _clf = None
    _device = None

    import gc
    gc.collect()

    try:
        import torch
        if torch.cuda.is_available():
            torch.cuda.empty_cache()
    except Exception as e:
        print(f"[Enrichment API] Aviso ao limpar cache torch: {e}")

    print("[Enrichment API] Modelo de sentimento descarregado da memória.")
    return True


# ── Mapeamento de labels do modelo para as 5 classes UrbanEdge ───────────────
def mapear_label(label: str, score: float) -> str:
    """
    O modelo devolve: Positive / Neutral / Negative (com P maiúsculo).
    Mapeamos para as 5 classes do sistema:
      Positive + score > 0.85  → muito_positivo
      Positive + score <= 0.85 → positivo
      Neutral                  → neutro
      Negative + score > 0.85  → muito_negativo
      Negative + score <= 0.85 → negativo
    """
    label_lower = label.lower()
    if label_lower == "positive":
        return "muito_positivo" if score > 0.85 else "positivo"
    elif label_lower == "negative":
        return "muito_negativo" if score > 0.85 else "negativo"
    return "neutro"


# ── Schemas Pydantic ──────────────────────────────────────────────────────────
class PredictRequest(BaseModel):
    texts: list[str]

class PredictResult(BaseModel):
    label: str    # muito_positivo | positivo | neutro | negativo | muito_negativo
    score: float  # confiança do modelo [0, 1]

class PredictResponse(BaseModel):
    results: list[PredictResult]
    device: str
    model: str


class UnloadResponse(BaseModel):
    unloaded: bool
    sentiment_model_loaded: bool


class FxRatesRequest(BaseModel):
    start_date: str
    end_date: str | None = None
    base_currencies: list[str] = Field(default_factory=lambda: ["USD", "GBP", "EUR"])
    quote_currency: str = "EUR"


class FxRate(BaseModel):
    rate_date: str
    base_currency: str
    quote_currency: str
    rate: float
    provider: str


class FxRatesResponse(BaseModel):
    rates: list[FxRate]
    provider: str
    deterministic: bool


class WeatherDailyRequest(BaseModel):
    start_date: str
    end_date: str | None = None
    locations: list[str] = Field(
        default_factory=lambda: [
            "lisboa-chiado",
            "porto-bonfim",
            "braga-centro",
            "guimaraes-centro",
        ]
    )


class WeatherDailyRecord(BaseModel):
    weather_date: str
    location: str
    city: str
    avg_temp_c: float
    precipitation_mm: float
    humidity_pct: int
    wind_kmh: float
    condition: str
    provider: str


class WeatherDailyResponse(BaseModel):
    weather: list[WeatherDailyRecord]
    provider: str
    deterministic: bool


# ── FX determinístico para enriquecimento ────────────────────────────────────
def parse_iso_date(value: str, field_name: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"{field_name} deve estar no formato YYYY-MM-DD.",
        )


def taxa_deterministica(data_ref: date, base_currency: str, quote_currency: str) -> float:
    base_currency = base_currency.upper()
    quote_currency = quote_currency.upper()

    if base_currency == quote_currency:
        return 1.0
    if quote_currency != "EUR":
        raise HTTPException(status_code=400, detail="Apenas quote_currency=EUR é suportado.")

    bases = {
        "USD": 0.92,
        "GBP": 1.17,
    }
    if base_currency not in bases:
        raise HTTPException(
            status_code=400,
            detail=f"Moeda base não suportada: {base_currency}",
        )

    digest = hashlib.sha256(f"{base_currency}:{quote_currency}:{data_ref.isoformat()}".encode("utf-8")).hexdigest()
    ruido = ((int(digest[:8], 16) % 1000) / 1000.0 - 0.5) * 0.01
    sazonalidade = math.sin(data_ref.toordinal() / 19.0 + len(base_currency)) * 0.015
    return round(bases[base_currency] + sazonalidade + ruido, 4)


LOCATIONS = {
    "lisboa-chiado": {"city": "Lisboa", "base_temp": 18.5, "rain_bias": 0.85, "wind_bias": 1.00},
    "porto-bonfim": {"city": "Porto", "base_temp": 16.8, "rain_bias": 1.25, "wind_bias": 1.10},
    "braga-centro": {"city": "Braga", "base_temp": 16.2, "rain_bias": 1.35, "wind_bias": 0.90},
    "guimaraes-centro": {"city": "Guimaraes", "base_temp": 16.0, "rain_bias": 1.30, "wind_bias": 0.85},
    "online": {"city": "Online", "base_temp": 17.0, "rain_bias": 1.00, "wind_bias": 1.00},
}


def weather_deterministico(data_ref: date, location: str) -> WeatherDailyRecord:
    location_norm = location.lower()
    meta = LOCATIONS.get(location_norm)
    if meta is None:
        raise HTTPException(status_code=400, detail=f"Local nao suportado: {location}")

    digest = hashlib.sha256(f"weather:{location_norm}:{data_ref.isoformat()}".encode("utf-8")).hexdigest()
    seed = int(digest[:8], 16)

    seasonal = math.sin((data_ref.timetuple().tm_yday - 80) / 365.0 * 2 * math.pi)
    temp_noise = ((seed % 1000) / 1000.0 - 0.5) * 3.0
    avg_temp = meta["base_temp"] + seasonal * 7.5 + temp_noise

    rain_signal = (int(digest[8:16], 16) % 1000) / 1000.0
    winter_factor = 1.3 if data_ref.month in (11, 12, 1, 2, 3) else 0.65
    precipitation = max(0.0, (rain_signal - 0.58) * 18.0 * meta["rain_bias"] * winter_factor)

    humidity = int(min(96, max(38, 58 + precipitation * 2.2 + (0.5 - rain_signal) * 18)))
    wind = 8.0 + ((int(digest[16:24], 16) % 1000) / 1000.0) * 18.0 * meta["wind_bias"]

    if precipitation >= 8:
        condition = "rain"
    elif precipitation >= 1.5:
        condition = "showers"
    elif humidity >= 78:
        condition = "cloudy"
    else:
        condition = "clear"

    return WeatherDailyRecord(
        weather_date=data_ref.isoformat(),
        location=location_norm,
        city=meta["city"],
        avg_temp_c=round(avg_temp, 1),
        precipitation_mm=round(precipitation, 1),
        humidity_pct=humidity,
        wind_kmh=round(wind, 1),
        condition=condition,
        provider="urbanedge_enrichment_api",
    )


# ── Endpoints ─────────────────────────────────────────────────────────────────
@app.get("/health")
def health():
    return {
        "status": "ok",
        "device": "gpu" if _device == 0 else ("cpu" if _device == -1 else "not_loaded"),
        "model": MODEL_NAME,
        "sentiment_model_loaded": _clf is not None,
        "capabilities": ["sentiment", "fx_rates", "weather_daily"],
    }


@app.post("/predict", response_model=PredictResponse)
def predict(payload: PredictRequest):
    if not payload.texts:
        raise HTTPException(status_code=400, detail="Lista de textos vazia.")

    BATCH_SIZE = 16  # conservador para CPU local
    results = []
    clf, device = obter_pipeline_sentimento()

    for i in range(0, len(payload.texts), BATCH_SIZE):
        batch = payload.texts[i : i + BATCH_SIZE]
        try:
            preds = clf(batch)
            for pred in preds:
                lbl = mapear_label(pred["label"], pred["score"])
                results.append(PredictResult(label=lbl, score=round(pred["score"], 4)))
        except Exception as e:
            # Se um batch falhar, devolve neutro para esse batch e continua
            print(f"[Enrichment API] Erro no batch de sentimento {i//BATCH_SIZE}: {e}")
            for _ in batch:
                results.append(PredictResult(label="neutro", score=0.5))

    return PredictResponse(
        results=results,
        device="gpu" if device == 0 else "cpu",
        model=MODEL_NAME,
    )


@app.post("/sentiment/unload", response_model=UnloadResponse)
def sentiment_unload():
    unloaded = descarregar_pipeline_sentimento()
    return UnloadResponse(
        unloaded=unloaded,
        sentiment_model_loaded=_clf is not None,
    )


@app.post("/fx/rates", response_model=FxRatesResponse)
def fx_rates(payload: FxRatesRequest):
    start_date = parse_iso_date(payload.start_date, "start_date")
    end_date = parse_iso_date(payload.end_date or payload.start_date, "end_date")
    if end_date < start_date:
        raise HTTPException(status_code=400, detail="end_date não pode ser anterior a start_date.")
    if (end_date - start_date).days > 366:
        raise HTTPException(status_code=400, detail="Intervalo máximo suportado: 366 dias.")

    quote_currency = payload.quote_currency.upper()
    bases = sorted({c.upper() for c in payload.base_currencies})
    provider = "urbanedge_enrichment_api"
    rates = []

    data_atual = start_date
    while data_atual <= end_date:
        for base_currency in bases:
            rates.append(
                FxRate(
                    rate_date=data_atual.isoformat(),
                    base_currency=base_currency,
                    quote_currency=quote_currency,
                    rate=taxa_deterministica(data_atual, base_currency, quote_currency),
                    provider=provider,
                )
            )
        data_atual += timedelta(days=1)

    return FxRatesResponse(rates=rates, provider=provider, deterministic=True)


@app.post("/weather/daily", response_model=WeatherDailyResponse)
def weather_daily(payload: WeatherDailyRequest):
    start_date = parse_iso_date(payload.start_date, "start_date")
    end_date = parse_iso_date(payload.end_date or payload.start_date, "end_date")
    if end_date < start_date:
        raise HTTPException(status_code=400, detail="end_date nao pode ser anterior a start_date.")
    if (end_date - start_date).days > 366:
        raise HTTPException(status_code=400, detail="Intervalo maximo suportado: 366 dias.")

    provider = "urbanedge_enrichment_api"
    records = []
    data_atual = start_date
    while data_atual <= end_date:
        for location in sorted({loc.lower() for loc in payload.locations}):
            records.append(weather_deterministico(data_atual, location))
        data_atual += timedelta(days=1)

    return WeatherDailyResponse(weather=records, provider=provider, deterministic=True)
