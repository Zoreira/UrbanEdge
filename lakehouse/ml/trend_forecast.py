"""
Avaliação analítica e previsão operacional de procura por SKU.

Modos:
- ML_MODE=evaluate: caixa analítica; compara candidatos e grava métricas.
- ML_MODE=forecast: pipeline operacional; aplica o modelo promovido por SKU,
  se existir, ou ML_FIXED_MODEL como fallback.
- ML_MODE=evaluate_and_forecast: avalia e publica o melhor por SKU.

- iceberg.audit.avaliacao_modelos_ml: metricas de validacao por SKU/modelo
- iceberg.gold.facto_previsoes_procura: previsoes futuras publicadas
- iceberg.audit.ml_model_registry: modelos promovidos pela sandbox
"""

import math
import os
import sys
from datetime import datetime, timezone

import pandas as pd
from statsmodels.tsa.holtwinters import ExponentialSmoothing

sys.path.insert(0, "/app/lakehouse/common")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "common"))
from spark_config_helper import build_spark

def get_env_int(key: str, default: int) -> int:
    val = os.getenv(key)
    if not val or val.strip() == "":
        return default
    return int(val)


def get_env_bool(key: str, default: bool = False) -> bool:
    val = os.getenv(key)
    if val is None or val.strip() == "":
        return default
    return val.lower() in {"1", "true", "yes", "sim"}


MIN_TRAINING_POINTS = get_env_int("ML_MIN_TRAINING_POINTS", 14)
FORECAST_HORIZON_DAYS = get_env_int("ML_FORECAST_HORIZON_DAYS", 7)
VALIDATION_DAYS = get_env_int("ML_VALIDATION_DAYS", 7)
ML_MODE = os.getenv("ML_MODE", "forecast").lower()
ML_FIXED_MODEL = os.getenv("ML_FIXED_MODEL", "holt_winters")
VALID_MODELS = {"naive_last_value", "moving_average_7d", "holt_winters"}
ML_PROMOTE_BEST = get_env_bool("ML_PROMOTE_BEST")
ML_USE_REGISTRY = get_env_bool("ML_USE_REGISTRY", True)
ML_VERBOSE = get_env_bool("ML_VERBOSE")
DATA_PROCESSO = os.getenv("DATA_PROCESSO")


def sql_str(value) -> str:
    return str(value).replace("'", "''")


def table_exists(spark, table_name: str) -> bool:
    try:
        return spark.catalog.tableExists(table_name)
    except Exception:
        return False


def fix_spark_date_bug(d_str):
    d_str = str(d_str)
    if d_str.startswith("+"):
        dias = int(d_str.replace("+", "").split("-")[0])
        return pd.to_datetime("1970-01-01") + pd.Timedelta(days=dias)
    return pd.to_datetime(d_str)


def preparar_serie(df_sku: pd.DataFrame, data_fim: pd.Timestamp | None = None) -> pd.Series:
    serie = (
        df_sku[["ds", "y"]]
        .copy()
        .assign(y=lambda df: pd.to_numeric(df["y"], errors="coerce").fillna(0.0))
        .groupby("ds", as_index=True)["y"]
        .sum()
        .sort_index()
    )
    fim = serie.index.max()
    if data_fim is not None and data_fim > fim:
        fim = data_fim
    idx = pd.date_range(serie.index.min(), fim, freq="D")
    return serie.reindex(idx, fill_value=0.0).astype(float)


def metricas(y_true: pd.Series, y_pred: pd.Series) -> dict:
    y_true = y_true.astype(float)
    y_pred = y_pred.astype(float).reindex(y_true.index).fillna(0.0)
    err = y_true - y_pred
    mae = float(err.abs().mean())
    rmse = float(math.sqrt((err ** 2).mean()))
    denom = (y_true.abs() + y_pred.abs()).replace(0, 1.0)
    smape = float((2.0 * err.abs() / denom).mean() * 100.0)
    return {
        "mae": round(mae, 4),
        "rmse": round(rmse, 4),
        "smape": round(smape, 4),
    }


def prever_naive(train: pd.Series, periods: int) -> pd.Series:
    valor = float(train.iloc[-1])
    idx = pd.date_range(train.index[-1] + pd.Timedelta(days=1), periods=periods, freq="D")
    return pd.Series([valor] * periods, index=idx)


def prever_media_movel(train: pd.Series, periods: int, window: int = 7) -> pd.Series:
    valor = float(train.tail(min(window, len(train))).mean())
    idx = pd.date_range(train.index[-1] + pd.Timedelta(days=1), periods=periods, freq="D")
    return pd.Series([valor] * periods, index=idx)


def prever_holt_winters(train: pd.Series, periods: int) -> tuple[pd.Series, int, float]:
    usar_sazonalidade = len(train) >= 21
    seasonal_periods = 7 if usar_sazonalidade else 0
    model = ExponentialSmoothing(
        train,
        trend="add",
        seasonal="add" if usar_sazonalidade else None,
        seasonal_periods=seasonal_periods or None,
        initialization_method="estimated",
    )
    fitted = model.fit(optimized=True)
    forecast = fitted.forecast(periods).clip(lower=0.0)
    residuos = train - fitted.fittedvalues.reindex(train.index)
    residual_std = float(residuos.std(ddof=0) or 0.0)
    return forecast, seasonal_periods, residual_std


def avaliar_modelos(serie: pd.Series) -> tuple[list[dict], str | None]:
    test_size = min(VALIDATION_DAYS, max(3, len(serie) // 4))
    if len(serie) - test_size < MIN_TRAINING_POINTS:
        return [], None

    train = serie.iloc[:-test_size]
    test = serie.iloc[-test_size:]
    candidatos = []

    for model_name, predictor in [
        ("naive_last_value", prever_naive),
        ("moving_average_7d", prever_media_movel),
    ]:
        pred = predictor(train, test_size)
        m = metricas(test, pred)
        candidatos.append({
            "model_name": model_name,
            "seasonal_periods": 0,
            "residual_std": float((train - train.mean()).std(ddof=0) or 0.0),
            **m,
        })

    try:
        pred, seasonal_periods, residual_std = prever_holt_winters(train, test_size)
        m = metricas(test, pred)
        candidatos.append({
            "model_name": "holt_winters",
            "seasonal_periods": seasonal_periods,
            "residual_std": residual_std,
            **m,
        })
    except Exception as exc:
        print(f"[TrendForecast] Holt-Winters falhou na validacao: {exc}")

    if not candidatos:
        return [], None
    melhor = sorted(candidatos, key=lambda r: (r["smape"], r["mae"], r["rmse"]))[0]["model_name"]
    for row in candidatos:
        row["selected"] = row["model_name"] == melhor
        row["validation_points"] = int(test_size)
        row["train_points"] = int(len(train))
    return candidatos, melhor


def prever_modelo_final(serie: pd.Series, model_name: str, periods: int) -> tuple[pd.Series, int, float]:
    if model_name == "naive_last_value":
        residual_std = float((serie - serie.shift(1)).dropna().std(ddof=0) or 0.0)
        return prever_naive(serie, periods), 0, residual_std
    if model_name == "moving_average_7d":
        residual_std = float((serie - serie.rolling(7, min_periods=1).mean()).std(ddof=0) or 0.0)
        return prever_media_movel(serie, periods), 0, residual_std
    return prever_holt_winters(serie, periods)


def gravar_avaliacao(spark, avaliacoes: list[dict]):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.audit")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.audit.avaliacao_modelos_ml (
            id_execucao STRING,
            chave_produto BIGINT,
            sku STRING,
            nome_modelo STRING,
            selecionado BOOLEAN,
            pontos_treino INT,
            pontos_validacao INT,
            mae DOUBLE,
            rmse DOUBLE,
            smape DOUBLE,
            periodos_sazonais INT,
            desvio_padrao_residuos DOUBLE,
            avaliado_em TIMESTAMP
        ) USING iceberg
    """)
    try:
        spark.sql("ALTER TABLE iceberg.audit.avaliacao_modelos_ml ADD COLUMN chave_produto BIGINT")
    except Exception:
        pass
    try:
        spark.sql("DROP TABLE IF EXISTS iceberg.gold.facto_avaliacao_modelos")
    except Exception as exc:
        print(f"[TrendForecast] Aviso: nao foi possivel remover tabela antiga de avaliacao em Gold: {exc}")
    if not avaliacoes:
        return
    valores = []
    for row in avaliacoes:
        valores.append(
            f"('{sql_str(row['run_id'])}','{sql_str(row['sku'])}','{sql_str(row['model_name'])}',"
            f"{str(row['selected']).lower()},{row['train_points']},{row['validation_points']},"
            f"{row['mae']},{row['rmse']},{row['smape']},{row['seasonal_periods']},"
            f"{round(float(row['residual_std']), 4)})"
        )
    for i in range(0, len(valores), 500):
        spark.sql(f"""
            INSERT INTO iceberg.audit.avaliacao_modelos_ml (
                id_execucao, chave_produto, sku, nome_modelo, selecionado,
                pontos_treino, pontos_validacao, mae, rmse, smape,
                periodos_sazonais, desvio_padrao_residuos, avaliado_em
            )
            SELECT
                v.id_execucao,
                p.chave_produto,
                v.sku,
                v.nome_modelo,
                v.selecionado,
                v.pontos_treino,
                v.pontos_validacao,
                v.mae,
                v.rmse,
                v.smape,
                v.periodos_sazonais,
                v.desvio_padrao_residuos,
                current_timestamp()
            FROM VALUES {', '.join(valores[i:i+500])}
                AS v(
                    id_execucao, sku, nome_modelo, selecionado, pontos_treino,
                    pontos_validacao, mae, rmse, smape, periodos_sazonais,
                    desvio_padrao_residuos
                )
            LEFT JOIN iceberg.gold.dimensao_produto p
              ON v.sku = p.sku
             AND p.registo_atual = true
        """)


def criar_model_registry(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.audit")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.audit.ml_model_registry (
            run_id STRING,
            sku STRING,
            model_name STRING,
            metric_name STRING,
            metric_value DOUBLE,
            mae DOUBLE,
            rmse DOUBLE,
            smape DOUBLE,
            train_points INT,
            validation_points INT,
            promoted BOOLEAN,
            promoted_at TIMESTAMP
        ) USING iceberg
    """)


def promover_melhores_modelos(spark, avaliacoes: list[dict]) -> int:
    selecionados = [row for row in avaliacoes if row.get("selected")]
    criar_model_registry(spark)
    if not selecionados:
        return 0

    valores = []
    for row in selecionados:
        valores.append(
            f"('{sql_str(row['run_id'])}','{sql_str(row['sku'])}','{sql_str(row['model_name'])}',"
            f"'smape',{row['smape']},{row['mae']},{row['rmse']},{row['smape']},"
            f"{row['train_points']},{row['validation_points']},true,current_timestamp())"
        )
    for i in range(0, len(valores), 500):
        spark.sql(f"INSERT INTO iceberg.audit.ml_model_registry VALUES {', '.join(valores[i:i+500])}")
    return len(selecionados)


def carregar_modelos_promovidos(spark) -> dict[str, str]:
    if not table_exists(spark, "iceberg.audit.ml_model_registry"):
        return {}
    rows = spark.sql("""
        SELECT sku, model_name
        FROM (
            SELECT
                sku,
                model_name,
                row_number() OVER (
                    PARTITION BY sku
                    ORDER BY promoted_at DESC, run_id DESC
                ) AS rn
            FROM iceberg.audit.ml_model_registry
            WHERE promoted = true
        )
        WHERE rn = 1
    """).collect()
    return {r["sku"]: r["model_name"] for r in rows if r["model_name"] in VALID_MODELS}


def gravar_previsoes(spark, previsoes: list[dict]):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")
    # FIX: CREATE TABLE IF NOT EXISTS em vez de CREATE OR REPLACE TABLE.
    # Preserva previsões de runs anteriores — run_id identifica cada execução.
    # Para o relatório (secção 5.5), isto permite comparar yhat de diferentes
    # datas de treino e mostrar evolução do modelo ao longo do tempo.
    spark.sql("""
        CREATE TABLE IF NOT EXISTS iceberg.gold.facto_previsoes_procura (
            id_execucao STRING,
            data_execucao DATE,
            chave_produto BIGINT,
            sku STRING,
            chave_data_prevista BIGINT,
            data_prevista DATE,
            horizonte_dias INT,
            nome_modelo STRING,
            periodos_sazonais INT,
            pontos_treino INT,
            desvio_padrao_residuos DOUBLE,
            procura_prevista DOUBLE,
            procura_prevista_min DOUBLE,
            procura_prevista_max DOUBLE,
            processado_em TIMESTAMP
        ) USING iceberg
    """)
    for ddl in [
        "ALTER TABLE iceberg.gold.facto_previsoes_procura ADD COLUMN data_execucao DATE",
        "ALTER TABLE iceberg.gold.facto_previsoes_procura ADD COLUMN chave_produto BIGINT",
        "ALTER TABLE iceberg.gold.facto_previsoes_procura ADD COLUMN chave_data_prevista BIGINT",
    ]:
        try:
            spark.sql(ddl)
        except Exception:
            pass
    if not previsoes:
        return
    if DATA_PROCESSO:
        try:
            spark.sql(f"""
                DELETE FROM iceberg.gold.facto_previsoes_procura
                WHERE data_execucao = DATE '{DATA_PROCESSO}'
            """)
        except Exception as exc:
            print(f"[TrendForecast] Aviso: nao foi possivel substituir previsoes do dia: {exc}")
    valores = []
    for p in previsoes:
        valores.append(
            f"('{sql_str(p['run_id'])}','{sql_str(p['sku'])}',DATE '{p['ds']}',"
            f"{p['horizon_days']},'{sql_str(p['model_name'])}',{p['seasonal_periods']},"
            f"{p['training_points']},{p['residual_std']},{p['yhat']},"
            f"{p['yhat_lower']},{p['yhat_upper']})"
        )
    datas_previstas = sorted({str(p["ds"]) for p in previsoes})
    if datas_previstas:
        datas_sql = ", ".join([f"(DATE '{d}')" for d in datas_previstas])
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW _datas_previsao_novas AS
            SELECT col1 AS data_prevista
            FROM VALUES {datas_sql}
        """)
        atualizar_dim_tempo_previsoes(spark)
    for i in range(0, len(valores), 500):
        spark.sql(f"""
            INSERT INTO iceberg.gold.facto_previsoes_procura (
                id_execucao, data_execucao, chave_produto, sku, chave_data_prevista, data_prevista,
                horizonte_dias, nome_modelo, periodos_sazonais, pontos_treino,
                desvio_padrao_residuos, procura_prevista, procura_prevista_min,
                procura_prevista_max, processado_em
            )
            SELECT
                v.id_execucao,
                {f"DATE '{DATA_PROCESSO}'" if DATA_PROCESSO else "CAST(current_timestamp() AS DATE)"},
                p.chave_produto,
                v.sku,
                t.chave_data,
                v.data_prevista,
                v.horizonte_dias,
                v.nome_modelo,
                v.periodos_sazonais,
                v.pontos_treino,
                v.desvio_padrao_residuos,
                v.procura_prevista,
                v.procura_prevista_min,
                v.procura_prevista_max,
                current_timestamp()
            FROM VALUES {', '.join(valores[i:i+500])}
                AS v(
                    id_execucao, sku, data_prevista, horizonte_dias, nome_modelo,
                    periodos_sazonais, pontos_treino, desvio_padrao_residuos,
                    procura_prevista, procura_prevista_min, procura_prevista_max
                )
            LEFT JOIN iceberg.gold.dimensao_produto p
              ON v.sku = p.sku
             AND p.registo_atual = true
            LEFT JOIN iceberg.gold.dimensao_tempo t ON v.data_prevista = t.data
        """)


def atualizar_dim_tempo_previsoes(spark):
    try:
        spark.sql("""
            CREATE TABLE IF NOT EXISTS iceberg.gold.dimensao_tempo (
                data DATE,
                chave_data BIGINT,
                ano INT,
                trimestre INT,
                mes INT,
                semana INT,
                dia_mes INT,
                dia_semana INT,
                fim_de_semana BOOLEAN,
                semana_mes INT,
                estacao STRING,
                feriado BOOLEAN,
                nome_mes STRING,
                nome_dia STRING,
                processado_em TIMESTAMP
            ) USING iceberg
        """)
        spark.sql("""
            CREATE OR REPLACE TEMP VIEW _forecast_dim_tempo AS
            WITH datas AS (
                SELECT data
                FROM iceberg.gold.dimensao_tempo
                UNION
                SELECT data_prevista AS data
                FROM iceberg.gold.facto_previsoes_procura
                UNION
                SELECT data_prevista AS data
                FROM _datas_previsao_novas
            )
            SELECT
                data,
                dense_rank() OVER (ORDER BY data) as chave_data,
                year(data) as ano,
                quarter(data) as trimestre,
                month(data) as mes,
                weekofyear(data) as semana,
                dayofmonth(data) as dia_mes,
                dayofweek(data) as dia_semana,
                dayofweek(data) IN (1, 7) as fim_de_semana,
                CAST(((dayofmonth(data) - 1) / 7) AS INT) + 1 as semana_mes,
                CASE
                    WHEN month(data) IN (12, 1, 2) THEN 'Inverno'
                    WHEN month(data) IN (3, 4, 5) THEN 'Primavera'
                    WHEN month(data) IN (6, 7, 8) THEN 'Verão'
                    ELSE 'Outono'
                END as estacao,
                CASE
                    WHEN month(data) = 1 AND dayofmonth(data) = 1 THEN true
                    WHEN month(data) = 4 AND dayofmonth(data) = 25 THEN true
                    WHEN month(data) = 6 AND dayofmonth(data) = 10 THEN true
                    WHEN month(data) = 12 AND dayofmonth(data) = 25 THEN true
                    ELSE false
                END as feriado,
                CASE month(data)
                    WHEN 1 THEN 'Janeiro'
                    WHEN 2 THEN 'Fevereiro'
                    WHEN 3 THEN 'Março'
                    WHEN 4 THEN 'Abril'
                    WHEN 5 THEN 'Maio'
                    WHEN 6 THEN 'Junho'
                    WHEN 7 THEN 'Julho'
                    WHEN 8 THEN 'Agosto'
                    WHEN 9 THEN 'Setembro'
                    WHEN 10 THEN 'Outubro'
                    WHEN 11 THEN 'Novembro'
                    WHEN 12 THEN 'Dezembro'
                END as nome_mes,
                CASE dayofweek(data)
                    WHEN 1 THEN 'Domingo'
                    WHEN 2 THEN 'Segunda'
                    WHEN 3 THEN 'Terça'
                    WHEN 4 THEN 'Quarta'
                    WHEN 5 THEN 'Quinta'
                    WHEN 6 THEN 'Sexta'
                    WHEN 7 THEN 'Sábado'
                END as nome_dia,
                current_timestamp() as processado_em
            FROM datas
        """)
        spark.sql("""
            MERGE INTO iceberg.gold.dimensao_tempo t
            USING _forecast_dim_tempo s
            ON t.data = s.data
            WHEN MATCHED THEN UPDATE SET
                t.chave_data = s.chave_data,
                t.ano = s.ano,
                t.trimestre = s.trimestre,
                t.mes = s.mes,
                t.semana = s.semana,
                t.dia_mes = s.dia_mes,
                t.dia_semana = s.dia_semana,
                t.fim_de_semana = s.fim_de_semana,
                t.semana_mes = s.semana_mes,
                t.estacao = s.estacao,
                t.feriado = s.feriado,
                t.nome_mes = s.nome_mes,
                t.nome_dia = s.nome_dia,
                t.processado_em = s.processado_em
            WHEN NOT MATCHED THEN INSERT (
                data, chave_data, ano, trimestre, mes, semana, dia_mes,
                dia_semana, fim_de_semana, semana_mes, estacao, feriado,
                nome_mes, nome_dia, processado_em
            ) VALUES (
                s.data, s.chave_data, s.ano, s.trimestre, s.mes, s.semana,
                s.dia_mes, s.dia_semana, s.fim_de_semana, s.semana_mes,
                s.estacao, s.feriado, s.nome_mes, s.nome_dia, s.processado_em
            )
        """)
    except Exception as e:
        print(f"[TrendForecast] Aviso: nao foi possivel atualizar dimensao_tempo: {e}")


def main():
    if ML_MODE not in {"evaluate", "forecast", "evaluate_and_forecast"}:
        raise ValueError(f"[TrendForecast] ML_MODE inválido: {ML_MODE}")
    if ML_FIXED_MODEL not in VALID_MODELS:
        raise ValueError(f"[TrendForecast] ML_FIXED_MODEL inválido: {ML_FIXED_MODEL}")

    if ML_MODE == "forecast":
        print(f"[TrendForecast] A gerar previsões. Fallback operacional: {ML_FIXED_MODEL}")
    elif ML_MODE == "evaluate":
        print("[TrendForecast] Caixa analítica: a avaliar modelos candidatos sem publicar previsões.")
    else:
        print("[TrendForecast] Caixa analítica: a avaliar candidatos e publicar o melhor por SKU.")

    spark = build_spark("UrbanEdge-TrendForecast")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    run_id = datetime.now(timezone.utc).strftime("ML-%Y%m%d-%H%M%S")
    modelos_promovidos = {}
    if ML_MODE == "forecast" and ML_USE_REGISTRY:
        modelos_promovidos = carregar_modelos_promovidos(spark)
        if modelos_promovidos:
            print(
                f"[TrendForecast] {len(modelos_promovidos)} modelos promovidos encontrados "
                f"em iceberg.audit.ml_model_registry."
            )
        else:
            print("[TrendForecast] Sem modelos promovidos; a usar fallback operacional.")

    try:
        fact_cols = spark.table("iceberg.gold.facto_tendencias_produto").columns
        procura_col = "procura_observada" if "procura_observada" in fact_cols else "unidades_vendidas"
        df = spark.sql("""
            SELECT
                sku,
                CAST(data_venda AS STRING) as raw_date,
                SUM({procura_col}) as y
            FROM iceberg.gold.facto_tendencias_produto
            GROUP BY sku, data_venda
        """.format(procura_col=procura_col))
        pdf = df.toPandas()
        if pdf.empty:
            print("[TrendForecast] facto_tendencias_produto vazia. Nada a treinar.")
            gravar_avaliacao(spark, [])
            gravar_previsoes(spark, [])
            spark.stop()
            return
        pdf["ds"] = pdf["raw_date"].apply(fix_spark_date_bug)
        n_skus = int(pdf["sku"].dropna().nunique())
        print(
            f"[TrendForecast] Série carregada: {len(pdf)} linhas, {n_skus} SKUs. "
            f"Modo={ML_MODE}; candidatos={', '.join(sorted(VALID_MODELS))}.",
            flush=True,
        )
    except Exception as e:
        print(f"[TrendForecast] Erro a ler facto_tendencias_produto: {e}")
        spark.stop()
        return

    avaliacoes = []
    previsoes = []
    modelos_treinados = 0
    data_fim_previsao = pd.to_datetime(DATA_PROCESSO) if DATA_PROCESSO else None

    skus = sorted(pdf["sku"].dropna().unique())
    total_skus = len(skus)
    for idx_sku, sku in enumerate(skus, start=1):
        serie = preparar_serie(
            pdf[pdf["sku"] == sku].sort_values("ds"),
            data_fim=data_fim_previsao,
        )
        if len(serie) < MIN_TRAINING_POINTS:
            print(
                f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                f"{len(serie)} dias < {MIN_TRAINING_POINTS}. Saltado.",
                flush=True,
            )
            continue

        modelo_para_prever = modelos_promovidos.get(sku, ML_FIXED_MODEL)

        if ML_MODE in {"evaluate", "evaluate_and_forecast"}:
            print(
                f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                f"a avaliar {len(VALID_MODELS)} modelos com {len(serie)} dias...",
                flush=True,
            )
            rows_eval, melhor_modelo = avaliar_modelos(serie)
            if not melhor_modelo:
                print(
                    f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                    "sem janela de validacao suficiente.",
                    flush=True,
                )
                continue
            for row in rows_eval:
                row["run_id"] = run_id
                row["sku"] = sku
                avaliacoes.append(row)
            modelo_para_prever = melhor_modelo
            if ML_MODE == "evaluate":
                modelos_treinados += 1
                melhor = [r for r in rows_eval if r["model_name"] == melhor_modelo][0]
                print(
                    f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                    f"melhor={melhor_modelo} "
                    f"(MAE={melhor['mae']}, RMSE={melhor['rmse']}, sMAPE={melhor['smape']}).",
                    flush=True,
                )
                continue

        try:
            forecast, seasonal_periods, residual_std = prever_modelo_final(
                serie, modelo_para_prever, FORECAST_HORIZON_DAYS
            )
        except Exception as exc:
            print(
                f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                f"modelo {modelo_para_prever} falhou: {exc}",
                flush=True,
            )
            continue

        for horizon_days, (ds, yhat) in enumerate(forecast.items(), start=1):
            yhat = max(0.0, float(yhat))
            previsoes.append({
                "run_id": run_id,
                "sku": sku,
                "ds": ds.date(),
                "horizon_days": int(horizon_days),
                "model_name": modelo_para_prever,
                "seasonal_periods": int(seasonal_periods),
                "training_points": int(len(serie)),
                "residual_std": round(float(residual_std), 4),
                "yhat": round(yhat, 2),
                "yhat_lower": round(max(0.0, yhat - 1.28 * residual_std), 2),
                "yhat_upper": round(yhat + 1.28 * residual_std, 2),
            })
        modelos_treinados += 1
        if ML_VERBOSE:
            print(
                f"[TrendForecast] [{idx_sku}/{total_skus}] SKU {sku}: "
                f"modelo={modelo_para_prever}, dias={len(serie)}",
                flush=True,
            )
        elif idx_sku == total_skus or idx_sku % 10 == 0:
            print(
                f"[TrendForecast] Progresso: {idx_sku}/{total_skus} SKUs processados.",
                flush=True,
            )

    gravar_avaliacao(spark, avaliacoes)
    if ML_PROMOTE_BEST:
        n_promovidos = promover_melhores_modelos(spark, avaliacoes)
        print(f"[TrendForecast] Modelos promovidos para registry: {n_promovidos}.")
    gravar_previsoes(spark, previsoes)

    print(
        f"[TrendForecast] Concluido. run_id={run_id}; "
        f"{modelos_treinados} SKUs processados; "
        f"{len(avaliacoes)} avaliacoes; {len(previsoes)} previsoes."
    )
    spark.stop()


if __name__ == "__main__":
    main()
