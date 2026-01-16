# OPENAPI_UI_PATCH_V1
from ares_tab_api import render_tab_conector_api

import os

# -------------------------
# Fingerprint (dedup/versionamento) — import seguro
# -------------------------
_FINGERPRINT_IMPORT_ERR = None
try:
    from ares_fingerprint import (
        compute_content_fingerprint,
        compute_schema_fingerprint,
        ares_registry_find_by_content_fp,
        ares_registry_find_last_by_schema_fp,
        ares_registry_update_fingerprints,
    )
except Exception as _e:
    _FINGERPRINT_IMPORT_ERR = str(_e)
    compute_content_fingerprint = None
    compute_schema_fingerprint = None
    ares_registry_find_by_content_fp = None
    ares_registry_find_last_by_schema_fp = None
    ares_registry_update_fingerprints = None

import pandas as pd

# =========================
# ARES Fingerprint V2 (Dedup + Versionamento)
# =========================
import hashlib
import json

def _norm_colname(c: str) -> str:
    return str(c).strip().lower()

def compute_schema_fingerprint(df) -> str:
    """
    Fingerprint de estrutura (família/versão):
    - nomes de colunas normalizados
    - dtype normalizado
    """
    cols = []
    for c in list(df.columns):
        cols.append((_norm_colname(c), str(getattr(df[c], "dtype", "unknown"))))
    cols_sorted = sorted(cols, key=lambda x: x[0])
    payload = json.dumps(cols_sorted, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()

def compute_content_fingerprint(df) -> str:
    """
    Fingerprint V2 por CONTEÚDO (deduplicação real):
    - normaliza nomes de colunas
    - ordena colunas
    - hash determinístico do dataset inteiro

    Observação:
    Usa pandas.util.hash_pandas_object para performance.
    Mantém estabilidade dentro do mesmo stack (pandas/py).
    """
    import pandas as pd

    # 1) normaliza colunas
    df2 = df.copy()
    df2.columns = [_norm_colname(c) for c in df2.columns]

    # 2) ordena colunas para não depender da ordem do arquivo
    df2 = df2.reindex(sorted(df2.columns), axis=1)

    # 3) hash por linha + colunas
    # inclui index=False para não depender do índice original
    row_hash = pd.util.hash_pandas_object(df2, index=False).values
    cols_payload = ("|".join(df2.columns)).encode("utf-8")

    h = hashlib.sha256()
    h.update(cols_payload)
    h.update(row_hash.tobytes())
    return h.hexdigest()

# --- ARES: fingerprint para evitar upload duplicado (mesmo nome diferente) ---
import hashlib

def ares_dataset_fingerprint(df: "pd.DataFrame", sample_rows: int = 400) -> str:
    """
    Gera uma impressão digital estável do dataset.
    Estratégia: normaliza colunas + usa amostra do conteúdo + shape.
    """
    try:
        dfx = df.copy()

        # normaliza nomes de coluna
        dfx.columns = [str(c).strip().lower() for c in dfx.columns]

        # shape
        n_rows, n_cols = dfx.shape

        # tipos (inferência simples)
        dtypes_sig = "|".join([f"{c}:{str(dfx[c].dtype)}" for c in dfx.columns])

        # amostra estável: início + fim (evita custo alto)
        if n_rows <= sample_rows:
            sample = dfx
        else:
            half = sample_rows // 2
            sample = pd.concat([dfx.head(half), dfx.tail(sample_rows - half)], axis=0)

        # padroniza valores para string (reduz ruído de tipos)
        sample2 = sample.fillna("").astype(str)

        # cria blob determinístico
        blob = []
        blob.append(f"rows={n_rows};cols={n_cols}")
        blob.append("cols=" + ",".join(dfx.columns))
        blob.append("dtypes=" + dtypes_sig)
        blob.append("data=" + "|".join([";".join(row) for row in sample2.values.tolist()]))

        raw = "\n".join(blob).encode("utf-8", errors="ignore")
        return hashlib.sha256(raw).hexdigest()
    except Exception:
        # fallback mínimo
        raw = (str(df.shape) + str(list(df.columns))).encode("utf-8", errors="ignore")
        return hashlib.sha256(raw).hexdigest()

def ares_registry_find_duplicate(engine, fingerprint: str):
    """
    Retorna (schema_name, table_name, created_at, source) se já existir.
    """
    if not fingerprint:
        return None
    try:
        q = text("""
            SELECT created_at, schema_name, table_name, source
            FROM lake_meta.ares_upload_registry
            WHERE dataset_fingerprint = :fp
            ORDER BY created_at DESC
            LIMIT 1
        """)
        with engine.connect() as c:
            r = c.execute(q, {"fp": fingerprint}).fetchone()
        return dict(r._mapping) if r else None
    except Exception:
        return None

def ares_cast_types_light(df: "pd.DataFrame") -> "pd.DataFrame":
    """Tenta normalizar tipos (datas e números) em dataframes vindos do Postgres.
    Não quebra caso não consiga (conversão tolerante).
    """
    try:
        import pandas as pd

        df2 = df.copy()

        # datas prováveis
        date_like = [c for c in df2.columns if str(c).lower().endswith(("_at","_date","data","dt","date"))]
        for c in date_like:
            try:
                df2[c] = pd.to_datetime(df2[c], errors="coerce")
            except Exception:
                pass

        # tenta converter números guardados como texto
        for c in df2.columns:
            if df2[c].dtype == object:
                # tentativa conservadora: só converte se muitos valores parecem número
                ser = df2[c].astype(str).str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
                looks_num = ser.str.match(r"^-?\d+(\.\d+)?$", na=False).mean()
                if looks_num >= 0.6:
                    df2[c] = pd.to_numeric(ser, errors="coerce")

        return df2
    except Exception:
        return df
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
import streamlit as st
import ares_demo
import ares_publish
import ares_pdf
import ares_upload
from ares_semaforo_render import ares_render_semaforo
from ares_semaforo import ares_semaforo_status
from ares_lgpd_badge import classify_lgpd_risk
from ares_masking import mask_df_visual
from ares_quality import ares_render_quality_score
from ares_quality import ares_render_quality_score
import plotly.express as px

# --- ARES: explicação automática (heurística leve)
try:
    from ares_explain import explain_chart
except Exception:
    explain_chart = None

import json
from pathlib import Path

from ares_api_connector import (
    ApiAuth,
    discover_openapi_json,
    load_openapi_spec,
    list_get_operations,
    build_base_url,
    call_get_dataframe,
    fetch_with_pagination,
)

# Carregar variáveis de ambiente
load_dotenv()

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "datalake_fiepi")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")

# Criar engine SQLAlchemy
engine_url = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(engine_url)

@st.cache_data
def listar_schemas():
    query = """
        SELECT schema_name
        FROM information_schema.schemata
        WHERE schema_name NOT IN ('pg_catalog', 'information_schema')
        ORDER BY schema_name;
    """
    df = pd.read_sql(query, engine)
    return df["schema_name"].tolist()

@st.cache_data
def listar_tabelas(schema: str):
    query = text(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = :schema
        ORDER BY table_name;
        """
    )
    df = pd.read_sql(query, engine, params={"schema": schema})
    return df["table_name"].tolist()

@st.cache_data
def carregar_dados(schema: str, tabela: str, limit: int = 10000):
    query = text(f'SELECT * FROM "{schema}"."{tabela}" LIMIT :limit')
    df = pd.read_sql(query, engine, params={"limit": limit})
    return df

def detectar_colunas_data(df: pd.DataFrame) -> list[str]:
    """
    Detecta colunas que provavelmente representam datas.
    - Se já forem datetime => inclui
    - Se forem texto e o nome sugerir data => tenta converter
    """
    date_cols: list[str] = []

    # datetime nativo
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            date_cols.append(c)

    # candidatos por nome
    candidatos: list[str] = []
    for c in df.columns:
        name = str(c).lower()
        if any(k in name for k in ["data", "date", "dt", "created", "updated", "emissao", "venc", "competencia"]):
            candidatos.append(c)

    # tentar converter texto -> datetime (sem quebrar)
    for c in candidatos:
        if c in date_cols:
            continue
        try:
            s = pd.to_datetime(df[c], errors="coerce", dayfirst=True)
            if s.notna().mean() >= 0.6:
                date_cols.append(c)
        except Exception:
            pass

    return date_cols

def aplicar_filtro_data(df: pd.DataFrame, col_data: str, dt_ini: pd.Timestamp, dt_fim: pd.Timestamp) -> pd.DataFrame:
    s = df[col_data]
    if not pd.api.types.is_datetime64_any_dtype(s):
        s = pd.to_datetime(s, errors="coerce", dayfirst=True)

    # normalizar timezone se vier
    try:
        s = s.dt.tz_localize(None)
    except Exception:
        pass

    mask = (s >= dt_ini) & (s <= dt_fim)
    return df.loc[mask].copy()

def detectar_colunas_categoricas(df: pd.DataFrame, max_distintos: int = 20) -> list[str]:
    """
    Detecta colunas categóricas (texto ou numéricas com poucos valores distintos)
    para uso em filtros por valores.
    """
    cat_cols: list[str] = []

    for c in df.columns:
        s = df[c]
        # ignora colunas totalmente nulas
        if s.dropna().empty:
            continue

        # texto
        if s.dtype == object:
            nunique = s.dropna().nunique()
            if 2 <= nunique <= max_distintos:
                cat_cols.append(c)
            continue

        # numéricas com poucos valores (ex.: ano, código pequeno)
        if pd.api.types.is_numeric_dtype(s):
            nunique = s.dropna().nunique()
            if 2 <= nunique <= max_distintos:
                cat_cols.append(c)

    return cat_cols

#função de carregar VISÕES

def carregar_visoes(path: str = "/srv/aresviz/visoes.json") -> dict:
    try:
        p = Path(path)
        if not p.exists():
            return {}
        with p.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}

#FIM

def limpar_visao():
    st.session_state.pop("schema_forcado", None)
    st.session_state.pop("tabela_forcado", None)
    st.session_state.pop("tabela_forcada", None)
    st.session_state.pop("tabela_forcada", None)
    st.session_state.pop("schema_select", None)
    st.session_state.pop("tabela_select", None)
    st.session_state["visao_radio"] = "(nenhuma)"

def aplicar_visao(visoes: dict):
    visao = st.session_state.get("visao_radio")

    if not visao or visao == "(nenhuma)":
        return

    cfg = visoes.get(visao)
    if not cfg:
        return

    schema_alvo = cfg.get("schema")
    tabela_alvo = cfg.get("tabela")

    # estes são usados pelo seu código de lógica
    st.session_state["schema_forcado"] = schema_alvo
    st.session_state["tabela_forcada"] = tabela_alvo
    st.session_state["tabela_forcado"] = tabela_alvo

    st.session_state["tabela_forcado"] = tabela_alvo
    # estes são os valores dos widgets (faz o selectbox mudar sozinho no próximo ciclo)
    st.session_state["open_pending_schema"] = schema_alvo
    st.session_state["open_pending_table"] = tabela_alvo
    st.rerun()

import json
from pathlib import Path
import tempfile
import os
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
from io import BytesIO
# compute_content_fingerprint, compute_schema_fingerprint, ares_registry_find_by_content_fp, ares_registry_find_last_by_schema_fp, ares_registry_update_fingerprints
VISOES_PATH = "/srv/aresviz/visoes.json"

def salvar_visoes(visoes: dict, path: str = VISOES_PATH) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)

    # escrita atômica (evita corromper o JSON)
    fd, tmp = tempfile.mkstemp(prefix="visoes_", suffix=".json", dir=str(p.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(visoes, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass

def salvar_visao_atual(nome: str, descricao: str = "", path: str = VISOES_PATH) -> bool:
    nome = (nome or "").strip()
    if not nome:
        return False

    visoes = carregar_visoes(path)

    schema = st.session_state.get("schema_select")
    tabela = st.session_state.get("tabela_select")
    tipo  = st.session_state.get("tipo_grafico_sel")
    x     = st.session_state.get("col_x_sel")
    y     = st.session_state.get("col_y_sel", [])  # FIX: key correta do multiselect

    if (not schema) or (not tabela) or (not tipo) or (not x) or (not y) or (hasattr(y,'__len__') and len(y)==0):
        return False

    visoes[nome] = {
        "schema": schema,
        "tabela": tabela,
        "tipo": tipo,
        "x": x,
        "y": y,
        "descricao": (descricao or "").strip()
    }

    salvar_visoes(visoes, path)
    return True

def carregar_view(schema, view_name):
    query = f'SELECT * FROM "{schema}"."{view_name}"'
    return pd.read_sql(query, engine)

# __METADATA_SAFE_BLOCK__
def _obter_metadados_tabela_safe(schema: str, tabela: str):
    """
    Metadados seguros via information_schema.
    Não faz COUNT pesado e não depende de pg_catalog.
    Retorna um dict com tipo e dataframe de colunas.
    """
    q_tipo = text("""
        SELECT table_type
        FROM information_schema.tables
        WHERE table_schema = :schema AND table_name = :tabela
        LIMIT 1
    """)
    df_tipo = pd.read_sql(q_tipo, engine, params={"schema": schema, "tabela": tabela})
    table_type = df_tipo["table_type"].iloc[0] if not df_tipo.empty else None

    q_cols = text("""
        SELECT ordinal_position AS pos,
               column_name,
               data_type,
               is_nullable
        FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :tabela
        ORDER BY ordinal_position
    """)
    df_cols = pd.read_sql(q_cols, engine, params={"schema": schema, "tabela": tabela})

    return {
        "schema": schema,
        "tabela": tabela,
        "table_type": table_type,
        "cols": df_cols,
    }

def obter_metadados_tabela(schema: str, tabela: str):
    # Wrapper compatível com o UI (garante que SEMPRE existe antes do main)
    return _obter_metadados_tabela_safe(schema, tabela)
# __METADATA_SAFE_BLOCK_END__

# __INSIGHTS_TABELA_BLOCK__
def calcular_insights_tabela(df: pd.DataFrame, top_n: int = 5) -> dict:
    """
    Insights rápidos (read-only) para impressionar no BI:
    - linhas/colunas
    - top colunas com mais nulos
    - classificação de colunas (num, cat, data)
    """
    if df is None:
        return {"linhas": 0, "colunas": 0, "nulos_top": [], "num": [], "cat": [], "dt": []}

    linhas = int(len(df))
    colunas = int(df.shape[1]) if hasattr(df, "shape") else 0

    # Tipos
    num = df.select_dtypes(include=["number"]).columns.tolist()

    # datas (por dtype ou heurística por nome)
    dt = []
    for c in df.columns:
        try:
            if pd.api.types.is_datetime64_any_dtype(df[c]):
                dt.append(c)
        except Exception:
            pass
    for c in df.columns:
        cl = str(c).lower()
        if c not in dt and (cl.startswith("dt_") or "data" in cl or "date" in cl):
            dt.append(c)

    # categóricas = resto
    cat = [c for c in df.columns if c not in num and c not in dt]

    # nulos (%)
    nulos_top = []
    try:
        if linhas > 0:
            frac = df.isna().mean().sort_values(ascending=False)
            for col, pct in frac.head(top_n).items():
                nulos_top.append((str(col), float(pct)))
    except Exception:
        pass

    return {
        "linhas": linhas,
        "colunas": colunas,
        "nulos_top": nulos_top,
        "num": num,
        "cat": cat,
        "dt": dt,
    }
# __INSIGHTS_TABELA_BLOCK_END__

# __DATA_DICTIONARY_BLOCK__
def gerar_dicionario_dados(df: pd.DataFrame, sample_rows: int = 5000, top_cols: int = 150) -> pd.DataFrame:
    """
    Dicionário de dados rápido e vendável:
    - Coluna, Tipo, % Nulos, Únicos (aprox), Exemplos
    Observação: calcula 'Únicos' e exemplos em amostra para não pesar.
    """
    if df is None or df.empty:
        return pd.DataFrame(columns=["coluna", "tipo", "%_nulos", "unicos_aprox", "exemplos"])

    # limita colunas para não explodir em tabelas gigantes
    cols = list(df.columns)[:top_cols]
    df2 = df[cols].copy()

    # amostra por linhas (determinística)
    if len(df2) > sample_rows:
        df2 = df2.sample(n=sample_rows, random_state=42)

    out = []
    n = len(df2)

    for c in df2.columns:
        ser = df2[c]
        # tipo
        try:
            tipo = str(ser.dtype)
        except Exception:
            tipo = "desconhecido"

        # % nulos
        try:
            pct_nulos = float(ser.isna().mean()) * 100.0 if n > 0 else 0.0
        except Exception:
            pct_nulos = 0.0

        # únicos (aprox na amostra)
        try:
            unicos = int(ser.nunique(dropna=True))
        except Exception:
            unicos = 0

        # exemplos (3)
        exemplos = []
        try:
            vals = ser.dropna()
            # converte pra string com cuidado
            vals = vals.astype(str)
            exemplos = vals.head(3).tolist()
        except Exception:
            exemplos = []

        out.append({
            "coluna": str(c),
            "tipo": tipo,
            "%_nulos": round(pct_nulos, 1),
            "unicos_aprox": unicos,
            "exemplos": ", ".join(exemplos) if exemplos else ""
        })

    df_out = pd.DataFrame(out)
    # ordena por % nulos desc para destacar problemas
    df_out = df_out.sort_values(["%_nulos", "coluna"], ascending=[False, True]).reset_index(drop=True)
    return df_out
# __DATA_DICTIONARY_BLOCK_END__

# =========================================================
# 🧠 DICIONÁRIO INTELIGENTE – CLASSIFICAÇÃO AUTOMÁTICA
# =========================================================

def classificar_coluna_inteligente(coluna: str, serie):
    nome = coluna.lower()

    if any(k in nome for k in ["cpf", "cnpj", "rg"]):
        return "🔴 Dado Sensível (LGPD)", "Identificação pessoal sensível"

    if any(k in nome for k in ["email", "e-mail"]):
        return "🟡 Dado Pessoal", "Endereço de e-mail"

    if any(k in nome for k in ["telefone", "celular", "fone"]):
        return "🟡 Dado Pessoal", "Contato telefônico"

    if any(k in nome for k in ["data", "dt_", "competencia", "ano", "mes"]):
        return "📅 Temporal", "Informação temporal"

    if serie.dtype.kind in "if":
        return "🧮 Métrica", "Valor numérico utilizado para análises"

    if serie.dtype == "object":
        return "🏷️ Categoria", "Classificação ou agrupamento"

    return "🟢 Operacional", "Dado operacional padrão"

def descricao_executiva_coluna(classificacao: str):
    if "LGPD" in classificacao:
        return (
            "⚠️ Este campo contém dados sensíveis protegidos pela LGPD. "
            "O acesso deve ser restrito e monitorado."
        )

    if "Dado Pessoal" in classificacao:
        return (
            "🔐 Campo com dado pessoal. Recomenda-se controle de acesso."
        )

    if "Métrica" in classificacao:
        return "📊 Métrica utilizada para análises e indicadores."

    if "Temporal" in classificacao:
        return "📅 Informação usada para análises ao longo do tempo."

    return "ℹ️ Campo operacional do sistema."
def sugerir_config_grafico(df):
    """
    IA leve (heurística): sugere tipo, X e Y com base no perfil do dataframe.
    Retorna dict: {"tipo": "...", "x": "...", "y": [..], "motivo": "..."}
    """
    import pandas as pd

    if df is None or getattr(df, "empty", True):
        return {"tipo": None, "x": None, "y": [], "motivo": "Sem dados para analisar."}

    # cópia leve
    d = df.copy()

    # ---------- Detectar colunas de data ----------
    date_cols = []
    for c in d.columns:
        s0 = d[c]
        if pd.api.types.is_datetime64_any_dtype(s0):
            date_cols.append(c)
            continue
        # tenta converter apenas se parecer data (amostra pequena)
        if pd.api.types.is_object_dtype(s0) or pd.api.types.is_string_dtype(s0):
            sample = s0.dropna().astype(str).head(50)
            if sample.empty:
                continue
            try:
                parsed = pd.to_datetime(sample, errors="coerce", dayfirst=True, utc=False)
                if parsed.notna().mean() >= 0.70:
                    date_cols.append(c)
            except Exception:
                pass

    # ---------- Colunas numéricas ----------
    num_cols = d.select_dtypes(include=["number"]).columns.tolist()

    # ---------- Colunas categóricas (baixa cardinalidade) ----------
    cat_cols = []
    for c in d.columns:
        if c in num_cols or c in date_cols:
            continue
        # baixa cardinalidade ou texto curto
        try:
            nun = d[c].dropna().astype(str).nunique()
            if 2 <= nun <= 50:
                cat_cols.append(c)
        except Exception:
            pass

    # ---------- Escolher X ----------
    x = None
    x_tipo = None

    # prioridade: data
    if date_cols:
        x = date_cols[0]
        x_tipo = "data"
    elif cat_cols:
        # pega a mais “organizada”: menor cardinalidade > 1
        best = None
        best_n = 10**9
        for c in cat_cols:
            try:
                n = d[c].dropna().astype(str).nunique()
                if 2 <= n < best_n:
                    best = c
                    best_n = n
            except Exception:
                pass
        x = best or cat_cols[0]
        x_tipo = "cat"
    else:
        # fallback: primeira coluna
        x = d.columns[0]
        x_tipo = "outro"

    # ---------- Escolher Y ----------
    y = []
    if num_cols:
        # escolhe as mais úteis: maior variância e com poucos nulos
        scored = []
        for c in num_cols:
            try:
                col = d[c]
                nonnull = col.notna().mean()
                var = float(col.dropna().var()) if col.dropna().shape[0] > 1 else 0.0
                scored.append((nonnull, var, c))
            except Exception:
                scored.append((0.0, 0.0, c))
        scored.sort(reverse=True)
        y = [scored[0][2]]
        # pega uma segunda se fizer sentido
        if len(scored) > 1:
            y.append(scored[1][2])

    # ---------- Escolher tipo ----------
    tipo = "Barra"
    motivo = []

    if x_tipo == "data" and y:
        tipo = "Linha"
        motivo.append("Detectei coluna de data → gráfico de linha funciona melhor.")
    elif x_tipo == "cat" and y:
        # se pouca categoria, pizza pode ser legal
        try:
            nun = d[x].dropna().astype(str).nunique()
            if 2 <= nun <= 8:
                tipo = "Pizza"
                # pizza usa só 1 Y
                y = y[:1]
                motivo.append("Poucas categorias → pizza ajuda leitura executiva.")
            else:
                tipo = "Barra"
                motivo.append("Categorias + numérico → barras é o padrão mais claro.")
        except Exception:
            tipo = "Barra"
    elif y:
        tipo = "Dispersão"
        y = y[:1]
        motivo.append("Sem data/categoria clara → dispersão como fallback.")
    else:
        tipo = "Linha"
        motivo.append("Não encontrei colunas numéricas para Y.")

    return {"tipo": tipo, "x": x, "y": y, "motivo": " ".join(motivo).strip()}

# ============================================================
# 📄 PDF Executivo (ReportLab) — ARES
# ============================================================
def _ares_safe_name(txt: str) -> str:
    import re
    txt = (txt or "").strip()
    txt = re.sub(r"[^a-zA-Z0-9._-]+", "_", txt)
    return txt[:120] if txt else "dataset"

def _ares_badge_text_qual(q):
    try:
        if q is None:
            return "—"
        v = float(str(q).strip())
        if v >= 80: return "🟢 " + str(int(round(v)))
        if v >= 60: return "🟡 " + str(int(round(v)))
        return "🔴 " + str(int(round(v)))
    except Exception:
        return "—"

def _ares_badge_text_lgpd(v):
    if v is None:
        return "—"
    t = str(v).strip().lower()
    if t in ("alto", "high", "vermelho", "red"):
        return "🔴 alto"
    if t in ("medio", "médio", "medium", "amarelo", "yellow"):
        return "🟡 médio"
    if t in ("baixo", "low", "verde", "green"):
        return "🟢 baixo"
    return "⚪ " + str(v)

def ares_generate_exec_pdf_bytes(engine, schema: str, table: str, reg_row: dict | None = None, sample_rows: int = 20):
    """
    Gera PDF executivo em memória (bytes) com:
    - Identificação do dataset
    - Qualidade/LGPD
    - Metadados de colunas
    - Amostra mascarada (se função mask_df_visual existir)
    Retorna: (pdf_bytes, filename)
    """
    import os
    import pandas as pd
    from sqlalchemy import text
    from datetime import datetime

    os.makedirs("/srv/aresviz/reports", exist_ok=True)

    # 1) Metadados de colunas
    q_cols = text("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :tabela
        ORDER BY ordinal_position
    """)
    df_cols = pd.read_sql(q_cols, engine, params={"schema": schema, "tabela": table})

    # 2) Amostra de dados
    df_sample = None
    try:
        # se existir carregar_dados no app, usa (melhor)
        if "carregar_dados" in globals():
            df_sample = carregar_dados(schema, table, limit=200)
        else:
            q = text(f'SELECT * FROM "{schema}"."{table}" LIMIT :lim')
            df_sample = pd.read_sql(q, engine, params={"lim": 200})
    except Exception:
        df_sample = None

    # 3) Mascaramento visual
    df_show = None
    try:
        if df_sample is not None and not df_sample.empty:
            if "mask_df_visual" in globals():
                df_show = mask_df_visual(df_sample).head(sample_rows)
            else:
                df_show = df_sample.head(sample_rows)
    except Exception:
        df_show = df_sample.head(sample_rows) if df_sample is not None else None

    # 4) Cabeçalhos/valores do registry
    created_at = None
    source = None
    notes = None
    quality_score = None
    lgpd_risk = None
    rows = None
    cols = None

    if reg_row:
        created_at = reg_row.get("created_at")
        source = reg_row.get("source")
        notes = reg_row.get("notes")
        quality_score = reg_row.get("quality_score")
        lgpd_risk = reg_row.get("lgpd_risk")
        rows = reg_row.get("rows")
        cols = reg_row.get("cols")

    # filename
    ts = datetime.now().strftime("%Y-%m-%d_%H%M%S")
    fname = f"ARES_RELATORIO_{_ares_safe_name(schema)}_{_ares_safe_name(table)}_{ts}.pdf"
    disk_path = f"/srv/aresviz/reports/{fname}"

    # 5) Monta PDF
    buff = BytesIO()
    doc = SimpleDocTemplate(buff, pagesize=A4, leftMargin=18*mm, rightMargin=18*mm, topMargin=15*mm, bottomMargin=15*mm)
    styles = getSampleStyleSheet()
    story = []

    story.append(Paragraph("ARES Data Lake — Relatório Executivo", styles["Title"]))
    story.append(Spacer(1, 6))

    story.append(Paragraph(f"<b>Dataset:</b> {schema}.{table}", styles["Normal"]))
    if created_at:
        story.append(Paragraph(f"<b>Publicado em:</b> {created_at}", styles["Normal"]))
    if source:
        story.append(Paragraph(f"<b>Fonte:</b> {source}", styles["Normal"]))
    if notes:
        story.append(Paragraph(f"<b>Notas:</b> {notes}", styles["Normal"]))

    story.append(Spacer(1, 6))
    story.append(Paragraph(f"<b>Qualidade:</b> {_ares_badge_text_qual(quality_score)} &nbsp;&nbsp; <b>LGPD:</b> {_ares_badge_text_lgpd(lgpd_risk)}", styles["Normal"]))
    if rows is not None or cols is not None:
        story.append(Paragraph(f"<b>Linhas:</b> {rows if rows is not None else '—'} &nbsp;&nbsp; <b>Colunas:</b> {cols if cols is not None else '—'}", styles["Normal"]))

    story.append(Spacer(1, 10))

    # Tabela de colunas (top 30)
    story.append(Paragraph("Dicionário (colunas)", styles["Heading2"]))
    col_data = [["Coluna", "Tipo", "Nullable"]]
    if not df_cols.empty:
        for _, r in df_cols.head(30).iterrows():
            col_data.append([str(r["column_name"]), str(r["data_type"]), str(r["is_nullable"])])
    else:
        col_data.append(["(indisponível)", "-", "-"])

    t = Table(col_data, colWidths=[70*mm, 60*mm, 25*mm])
    t.setStyle(TableStyle([
        ("BACKGROUND", (0,0), (-1,0), colors.HexColor("#f0f0f0")),
        ("TEXTCOLOR", (0,0), (-1,0), colors.black),
        ("GRID", (0,0), (-1,-1), 0.25, colors.grey),
        ("FONTNAME", (0,0), (-1,0), "Helvetica-Bold"),
        ("FONTSIZE", (0,0), (-1,-1), 9),
        ("VALIGN", (0,0), (-1,-1), "TOP"),
        ("ROWBACKGROUNDS", (0,1), (-1,-1), [colors.white, colors.HexColor("#fbfbfb")]),
    ]))
    story.append(t)
    story.append(Spacer(1, 10))

    # Amostra
    story.append(Paragraph("Amostra (mascarada)", styles["Heading2"]))
    if df_show is not None and not df_show.empty:
        # limita colunas pra caber
        df2 = df_show.copy()
        if df2.shape[1] > 8:
            df2 = df2.iloc[:, :8]
        # converte tudo pra string (PDF)
        data = [list(df2.columns)]
        for _, row in df2.iterrows():
            data.append([str(x)[:50] for x in row.tolist()])

        t2 = Table(data, repeatRows=1)
        t2.setStyle(TableStyle([
            ("BACKGROUND", (0,0), (-1,0), colors.HexColor("#f0f0f0")),
            ("GRID", (0,0), (-1,-1), 0.25, colors.grey),
            ("FONTNAME", (0,0), (-1,0), "Helvetica-Bold"),
            ("FONTSIZE", (0,0), (-1,-1), 8),
            ("VALIGN", (0,0), (-1,-1), "TOP"),
        ]))
        story.append(t2)
    else:
        story.append(Paragraph("(amostra indisponível)", styles["Normal"]))

    story.append(Spacer(1, 12))
    story.append(Paragraph(f"Gerado automaticamente pelo ARES em {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}", styles["Normal"]))

    doc.build(story)

    pdf_bytes = buff.getvalue()
    buff.close()

    # salva em disco (opcional, mas útil)
    try:
        with open(disk_path, "wb") as f:
            f.write(pdf_bytes)
    except Exception:
        pass

    return pdf_bytes, fname

# API_DIRETA_TAB_STUB_V2
def render_tab_api_direta(engine):
    import streamlit as st
    import pandas as pd
    import requests
    from requests.auth import HTTPBasicAuth

    st.subheader("🔌 API Direta")
    st.caption("Cole a URL do endpoint (ex.: RealizaConsulta). Informe autenticação e faça Preview/Importar para gerar gráficos.")

    # prefixo único para não colidir keys com outras abas
    if "api_direta_key_prefix" not in st.session_state:
        st.session_state["api_direta_key_prefix"] = "api_direta_v1"
    KP = st.session_state["api_direta_key_prefix"]

    col1, col2 = st.columns([2,1], gap='large')
    with col1:
        with st.form(f"{KP}__form", clear_on_submit=False):
            url = st.text_input("URL do endpoint", value=st.session_state.get(f"{KP}__url", ""), placeholder="http://.../api/framework/v1/.../RealizaConsulta/...", key=f"{KP}__url_in")
            auth_mode = st.selectbox("Tipo de autenticação", ["none","basic","bearer"], index=1, key=f"{KP}__auth_mode")
            user = ""; pwd = ""; token = ""
            if auth_mode == "basic":
                user = st.text_input("Usuário", value=st.session_state.get(f"{KP}__user", ""), key=f"{KP}__user")
                pwd  = st.text_input("Senha", type="password", value=st.session_state.get(f"{KP}__pwd", ""), key=f"{KP}__pwd")
            elif auth_mode == "bearer":
                token = st.text_input("Bearer Token", type="password", value=st.session_state.get(f"{KP}__token", ""), key=f"{KP}__token")
            ok = st.form_submit_button("✅ Aplicar", use_container_width=False)
        if ok:
            st.session_state[f"{KP}__url"] = url
            st.success("✅ Configuração aplicada (salva apenas na sessão)")

        st.success("✅ API Direta pronta — use o bloco abaixo")

        def _fetch_df(_url: str, _auth_mode: str, _user: str, _pwd: str, _token: str):
            headers = {"Accept":"application/json"}
            kwargs = {"headers": dict(headers), "timeout": 120}
            if _auth_mode == "basic":
                kwargs["auth"] = HTTPBasicAuth(_user or "", _pwd or "")
            elif _auth_mode == "bearer":
                if _token:
                    kwargs["headers"]["Authorization"] = "Bearer " + _token
            r = requests.get(_url, **kwargs)
            r.raise_for_status()
            j = r.json()
            if isinstance(j, list):
                return pd.json_normalize(j)
            if isinstance(j, dict):
                for k in ("data","items","value","result","results","rows"):
                    v = j.get(k)
                    if isinstance(v, list):
                        return pd.json_normalize(v)
            return pd.json_normalize(j)

        with st.expander("🔌 API Direta — Preview / Importar", expanded=True):
            cA, cB = st.columns(2)
            with cA:
                btn_preview = st.button("▶️ Preview API (GET)", use_container_width=True, key=f"{KP}__btn_preview")
            with cB:
                btn_import = st.button("📥 Importar p/ sessão (api_df_raw)", use_container_width=True, key=f"{KP}__btn_import")

            n_preview = st.slider("Linhas de preview", 5, 200, 25, 5, key=f"{KP}__n_preview")

            # ler valores atuais da sessão
            url2 = st.session_state.get(f"{KP}__url", "")
            auth2 = st.session_state.get(f"{KP}__auth_mode", "basic")
            user2 = st.session_state.get(f"{KP}__user", "")
            pwd2  = st.session_state.get(f"{KP}__pwd", "")
            tok2  = st.session_state.get(f"{KP}__token", "")

            if btn_preview or btn_import:
                if not url2.strip():
                    st.error("Informe a URL do endpoint.")
                else:
                    try:
                        df = _fetch_df(url2.strip(), auth2, user2, pwd2, tok2)
                        st.session_state[f"{KP}__df"] = df
                        st.success(f"✅ OK: {len(df)} linhas, {len(df.columns)} colunas")
                        st.dataframe(df.head(int(n_preview)), use_container_width=True)
                        if btn_import:
                            st.session_state["api_df_raw"] = df
                            st.success("📥 Importado para sessão como api_df_raw")
                    except Exception as e:
                        st.error(f"Falha ao ler API Direta: {e}")

    with col2:
        st.write("**Boas práticas**")
        st.markdown("- Não salvamos senha no banco.\n- Senha fica só na sessão.\n- Comece com preview antes de importar tudo.")

    st.divider()
    st.subheader('🚀 Publicar no Data Lake (lake_api)')
    table_name = st.text_input('Nome da tabela destino (schema lake_api)', value='api_direta_dataset', key='k_api_direta_table_v3')
    colA, colB, colC = st.columns([1,1,2])
    with colA:
        btn_pub = st.button('🚀 Publicar agora', use_container_width=True, key='k_api_direta_publish_v3')
    with colB:
        btn_check = st.button('🔎 Validar antes', use_container_width=True, key='k_api_direta_validate_v3')
    with colC:
        st.caption('Publica o DataFrame da sessão (api_df_raw) no schema lake_api com o nome informado.')
    df_to_pub = st.session_state.get('api_df_raw')
    if btn_check:
        if df_to_pub is None:
            st.error('Nada carregado: gere/importe primeiro para criar api_df_raw.')
        else:
            st.success('OK para publicar: %s linhas, %s colunas -> lake_api.%s' % (len(df_to_pub), len(df_to_pub.columns), table_name))
    if btn_pub:
        if df_to_pub is None:
            st.error('Nada para publicar: primeiro use Preview/Importar para gerar api_df_raw.')
        elif not str(table_name).strip():
            st.error('Informe um nome de tabela válido.')
        else:
            try:
                publish_api_dataframe(engine, df_to_pub, table_name)
                st.success('Publicado com sucesso em lake_api.%s ✅' % table_name)
            except Exception as e:
                st.error('Falha ao publicar: %s' % e)
def main():
    import os

    # ✅ PRIMEIRA chamada Streamlit (obrigatório)
    st.set_page_config(page_title="AresViz", layout="wide")

    ROLE = os.getenv("ARESVIZ_ROLE", "tecnico").lower()

    st.markdown("## 🧠 Ares Data Lake – Painel Analítico")
    st.caption("Visualização simplificada dos dados corporativos • FIEPI")

    tab_exec, tab_bi, tab_gov, tab_api, tab_api_direta = st.tabs(["📊 Executivo", "🧩 BI Exploratório", "🧠 Governança & LGPD", "🌐 Conector API", "🔌 API Direta"])

    st.sidebar.header("Filtros / Configurações")

    # =========================
    # TAB 1 — EXECUTIVO
    # =========================
    with tab_exec:
        st.sidebar.markdown("## 📊 Dashboards Executivos")

        dashboard_exec = st.sidebar.radio(
            "Selecione o dashboard",
            ["(nenhum)", "SENAI – Visão Geral"],
            key="dashboard_exec"
        )
        st.sidebar.markdown("---")

        if dashboard_exec == "SENAI – Visão Geral":
            st.markdown("## 📊 Dashboard Executivo – SENAI PI")
            st.caption("Indicadores consolidados de matrículas")

            df_exec = carregar_view("lake_rm", "senaipi_grf_0001_v2")

            mensal = (
                df_exec.groupby("competencia", as_index=False)["qtd_matricula"]
                .sum()
                .sort_values("competencia")
            )
            st.subheader("📈 Evolução Mensal de Matrículas")
            st.plotly_chart(
                px.line(mensal, x="competencia", y="qtd_matricula", markers=True),
                use_container_width=True
            )

            unidade = (
                df_exec.groupby("unidade", as_index=False)["qtd_matricula"]
                .sum()
                .sort_values("qtd_matricula", ascending=False)
            )
            st.subheader("🏫 Matrículas por Unidade")
            st.plotly_chart(
                px.bar(unidade, x="unidade", y="qtd_matricula", text_auto=True),
                use_container_width=True
            )

            faixa = (
                df_exec.groupby("faixa_etaria", as_index=False)["qtd_matricula"]
                .sum()
            )
            st.subheader("👥 Perfil Etário dos Alunos")
            st.plotly_chart(
                px.pie(faixa, names="faixa_etaria", values="qtd_matricula", hole=0.4),
                use_container_width=True
            )
        else:
            st.info("Selecione um dashboard executivo no menu lateral.")

        # =========================
        # 📚 Tela Executiva de Datasets
        # =========================
        st.markdown("---")
        st.subheader("📚 Datasets publicados (Uploads)")

        st.caption("Publicações via upload CSV/Excel (lake_meta.ares_upload_registry).")

        def _badge_qualidade(q):
            try:
                if q is None:
                    return "—"
                q = float(q)
                if q >= 80:
                    return f"🟢 {q:.0f}"
                if q >= 60:
                    return f"🟡 {q:.0f}"
                return f"🔴 {q:.0f}"
            except Exception:
                return "—"

        def _badge_lgpd(v):
            if v is None:
                return "—"

            t = str(v).strip().lower()

            # aceita: baixo/médio/alto e verde/amarelo/vermelho
            if t in ("alto", "high", "vermelho", "red"):
                return "🔴 alto"
            if t in ("medio", "médio", "medium", "amarelo", "yellow"):
                return "🟡 médio"
            if t in ("baixo", "low", "verde", "green"):
                return "🟢 baixo"

            return f"⚪ {t}"
            t = str(v).strip().lower()

            # aceita formatos: baixo/médio/alto e verde/amarelo/vermelho
            if t in ("alto", "high", "vermelho", "red"):
                return "🔴 alto"
            if t in ("medio", "médio", "medium", "amarelo", "yellow"):
                return "🟡 médio"
            if t in ("baixo", "low", "verde", "green"):
                return "🟢 baixo"

            # fallback
            return f"⚪ {t}"

        try:
            _reg_exec = pd.read_sql(
"""
SELECT created_at, schema_name, table_name, rows, cols, source, notes, quality_score, lgpd_risk
FROM lake_meta.ares_upload_registry
ORDER BY created_at DESC
LIMIT 200
""",
                engine
            )
        except Exception as e:
            st.warning("Não consegui ler o registry de uploads: " + str(e))
            _reg_exec = pd.DataFrame()

        if _reg_exec.empty:
            st.info("Ainda não há datasets publicados via upload.")
        else:
            # filtros
            f1, f2, f3 = st.columns([3,2,2])
            q = f1.text_input("🔎 Buscar (schema/tabela/origem)", value="", key="exec_ds_search")
            lg = f2.selectbox("Filtro LGPD", ["(todos)", "baixo", "médio", "alto"], index=0, key="exec_ds_lgpd")
            so = f3.selectbox("Ordenar", ["Mais recentes", "Qualidade (maior)", "Qualidade (menor)"], index=0, key="exec_ds_sort")

            df = _reg_exec.copy()
            df["_lgpd_norm"] = df["lgpd_risk"].astype(str).str.strip().str.lower().replace({"medio":"médio","vermelho":"alto","amarelo":"médio","verde":"baixo"})

            if q.strip():
                qq = q.strip().lower()
                df = df[
                    df["schema_name"].astype(str).str.lower().str.contains(qq, na=False) |
                    df["table_name"].astype(str).str.lower().str.contains(qq, na=False) |
                    df["source"].astype(str).str.lower().str.contains(qq, na=False)
                ]

            if lg != "(todos)":
                df = df[df["_lgpd_norm"] == lg.lower()]

            if so == "Qualidade (maior)":
                df = df.sort_values(by="quality_score", ascending=False, na_position="last")
            elif so == "Qualidade (menor)":
                df = df.sort_values(by="quality_score", ascending=True, na_position="last")
            else:
                df = df.sort_values(by="created_at", ascending=False)

            df["QUALIDADE"] = df["quality_score"].apply(_badge_qualidade)
            df["LGPD"] = df["lgpd_risk"].apply(_badge_lgpd)

            view = df[["created_at","schema_name","table_name","rows","cols","QUALIDADE","LGPD","source"]].copy()
            st.dataframe(view, width="stretch", height=260)

            st.markdown("#### ⚡ Ações rápidas (1-clique)")

            for i, r in df.head(25).iterrows():

                schema = str(r.get("schema_name","")).strip()

                table  = str(r.get("table_name","")).strip()

                if not schema or not table:

                    continue

                c1, c2, c3, c4 = st.columns([6,2,2,2])

                c1.write(f"**{schema}.{table}**  |  Qual: {r.get('QUALIDADE','—')}  |  LGPD: {r.get('LGPD','—')}")

                if c2.button("📂 Abrir", key=f"exec_open_{i}"):

                    st.session_state["demo_ativo"] = False

                    st.session_state["demo_df"] = None

                    st.session_state["open_pending_schema"] = schema

                    st.session_state["open_pending_table"] = table

                    st.session_state["jump_to_graph"] = False

                    st.rerun()

                if c3.button("📈 Abrir + Gráficos", key=f"exec_open_graph_{i}"):

                    st.session_state["demo_ativo"] = False

                    st.session_state["demo_df"] = None

                    st.session_state["open_pending_schema"] = schema

                    st.session_state["open_pending_table"] = table

                    st.session_state["jump_to_graph"] = True

                    st.rerun()

                c4.write("")
    # =========================
    # TAB 2 — BI EXPLORATÓRIO
    # =========================
    with tab_bi:
        if ROLE != "tecnico":
            st.warning("🔒 Acesso restrito ao BI Exploratório.")
            # st.stop()  # DESATIVADO: não travar outras abas
        st.markdown("## 🧩 BI Exploratório")

        # --- Hint: quando o usuário clica em "Abrir + Gráficos" na lista de publicações ---

        if st.session_state.get("jump_to_graph"):

            st.info("📈 Tabela aberta! Agora role até **Configuração do gráfico** e clique em **Gerar** (a sugestão automática já aparece).")

            # não mantém para sempre

            st.session_state["jump_to_graph"] = False

        with st.expander("🚀 Modo Demo (1-clique)", expanded=False):
            st.caption("Carrega um dataset sintético (sem dados reais) e demonstra: máscara LGPD, score, semáforo, gráfico, explicação e PDF.")
            _rows = st.slider("Tamanho do demo (linhas)", 300, 5000, 1200, step=100, key="demo_rows")
            _auto = st.checkbox("Gerar gráfico + explicação automaticamente", value=True, key="demo_auto")
            _apply = st.button("🚀 Ativar Demo agora", key="btn_demo_activate")

            if _apply:
                try:
                    df_demo = ares_demo.build_demo_df(int(_rows))
                    st.session_state["demo_df"] = df_demo
                    st.session_state["demo_ativo"] = True

                    # injeta como fonte temporária nesta aba
                    df = df_demo
                    df_filtrado = df_demo
                    st.success("Demo ativado: dataset carregado como fonte temporária do BI Exploratório.")
                    # 🎬 Roteiro de Demo (UAU sem risco)
                    st.markdown("#### 🎬 Roteiro de Demo (recomendação pronta)")
                    st.caption("Clique para aplicar recomendações (tipo, X e Y). Depois, no gerador de gráfico do BI Exploratório, basta clicar em **Gerar**.")

                    # Sugestão segura e padrão
                    _rec_tipo = "line"
                    _rec_x = "competencia" if "competencia" in df_demo.columns else df_demo.columns[0]
                    _rec_y = "qtd_matricula" if "qtd_matricula" in df_demo.columns else (df_demo.select_dtypes(include=["number"]).columns.tolist()[:1] or [df_demo.columns[1]])[0]

                    cR1, cR2, cR3 = st.columns(3)
                    cR1.write("**Tipo**: " + str(_rec_tipo))
                    cR2.write("**X**: " + str(_rec_x))
                    cR3.write("**Y**: " + str(_rec_y))

                    if st.button("🎬 Aplicar recomendações no BI Exploratório", key="btn_demo_script_apply"):
                        st.session_state["demo_ativo"] = True
                        st.session_state["demo_pref_tipo"] = _rec_tipo
                        st.session_state["demo_pref_x"] = _rec_x
                        st.session_state["demo_pref_y"] = _rec_y
                        st.success("Recomendações aplicadas. Agora role para o gerador de gráfico e clique em **Gerar**.")

                    # Mostra preview já mascarado
                    try:
                        st.dataframe(mask_df_visual(df_demo).head(80), use_container_width=True)
                    except Exception:
                        st.dataframe(df_demo.head(80), use_container_width=True)

                    # Score + Semáforo
                    try:
                        _qs = ares_quality_score(df_demo) if 'ares_quality_score' in globals() else None
                        st.caption("Score de Qualidade (demo): " + (str(_qs) if _qs is not None else "N/A"))
                        try:
                            sem = ares_semaforo_status(_qs, "amarelo")
                            ares_render_semaforo(st, sem) if 'ares_render_semaforo' in globals() else st.info(sem.get("emoji","🟡") + " " + sem.get("titulo","ATENÇÃO"))
                        except Exception:
                            pass
                    except Exception:
                        pass

                    # Gráfico + explicação (efeito UAU)

                    if _auto:

                        st.info("Auto-gráfico do Demo está desativado para estabilidade. Use os controles do BI Exploratório abaixo para gerar o gráfico.")
                except Exception as e:
                    st.error("Falha ao ativar demo: " + str(e))

        
        # --- Guard: se Demo estiver ativo, usa dataset demo e não carrega tabela real ---
        _demo_on = st.session_state.get("demo_ativo") and st.session_state.get("demo_df") is not None
        if _demo_on:
            st.markdown("### 🧪 Demo ativo")
            st.info("Você está no **modo demonstração**. O BI Exploratório está usando um dataset sintético (sem dados reais).")
            cD1, cD2 = st.columns([1, 2])
            if cD1.button("🧹 Desativar Demo", key="btn_demo_off_guard"):
                st.session_state["demo_ativo"] = False
                st.session_state["demo_df"] = None
                st.success("Demo desativado. Voltando para o modo Data Lake...")
                st.rerun()
            df = st.session_state["demo_df"]
            df_filtrado = df

            # --- 📈 Gerar gráfico dentro do DEMO (antes do stop) ---
            st.markdown("#### 📈 Gráfico (Demo)")
            st.caption("Escolha X/Y e clique em **Gerar**. (Somente dataset demo — não usa dados reais)")

            # Defaults do roteiro (se existir)
            _pref_tipo = st.session_state.get("demo_pref_tipo", "line")
            _pref_x = st.session_state.get("demo_pref_x", None)
            _pref_y = st.session_state.get("demo_pref_y", None)

            _cols = df.columns.tolist()
            _num_cols = df.select_dtypes(include=["number"]).columns.tolist()

            cG1, cG2, cG3 = st.columns(3)
            _tipo = cG1.selectbox("Tipo de gráfico (Demo)", ["line","bar","area","scatter","pie"], index=["line","bar","area","scatter","pie"].index(_pref_tipo) if _pref_tipo in ["line","bar","area","scatter","pie"] else 0, format_func=lambda v: {"line":"Linha","bar":"Barra","area":"Área","scatter":"Dispersão","pie":"Pizza"}.get(v,v), key="demo_chart_tipo")
            _x = cG2.selectbox("X (Demo)", _cols, index=(_cols.index(_pref_x) if _pref_x in _cols else 0), key="demo_chart_x")
            _y_opts = _num_cols if _num_cols else _cols
            _y = cG3.selectbox("Y (Demo)", _y_opts, index=(_y_opts.index(_pref_y) if _pref_y in _y_opts else 0), key="demo_chart_y")

            if st.button("📈 Gerar gráfico (Demo)", key="btn_demo_plot"):
                try:
                    _dfp = df.copy()
                    if _tipo == "line":
                        fig = px.line(_dfp, x=_x, y=_y)
                    elif _tipo == "bar":
                        fig = px.bar(_dfp, x=_x, y=_y)
                    elif _tipo == "area":
                        fig = px.area(_dfp, x=_x, y=_y)
                    elif _tipo == "scatter":
                        fig = px.scatter(_dfp, x=_x, y=_y)
                    else:
                        # pie: precisa de names/values
                        fig = px.pie(_dfp, names=_x, values=_y)
                    st.plotly_chart(fig, use_container_width=True)
                    # --- 🧠 Explicação automática (Demo)
                    if explain_chart is not None:
                        try:
                            st.markdown("#### 🧠 Explicação automática (Demo)")
                            _exp = explain_chart(df, _tipo, _x, _y)
                            if _exp.get("resumo"):
                                st.write(_exp["resumo"])
                            if _exp.get("bullets"):
                                for b in _exp["bullets"]:
                                    st.write("• " + str(b))
                            if _exp.get("alerta"):
                                st.warning("⚠️ " + str(_exp["alerta"]))
                        except Exception as e:
                            st.caption("Explicação automática indisponível: " + str(e))

                except Exception as e:
                    st.error("Falha ao gerar gráfico (Demo): " + str(e))

            # st.stop()  # DEMO_GUARD_STOP (desativado: não travar outras abas)
        st.caption("Escolha Schema/Tabela, aplique filtros e monte gráficos.")

        # --------- Visões Salvas ----------
        visoes = carregar_visoes()
        st.sidebar.subheader("📌 Visões Salvas")
        st.sidebar.radio(
            "Selecione uma visão",
            ["(nenhuma)"] + list(visoes.keys()),
            key="visao_radio",
            on_change=aplicar_visao,
            args=(visoes,)
        )

        st.sidebar.write("---")
        st.sidebar.subheader("💾 Salvar visão atual")
        nome_visao = st.sidebar.text_input("Nome da visão", key="novo_nome_visao")
        desc_visao = st.sidebar.text_input("Descrição (opcional)", key="novo_desc_visao")

        if st.sidebar.button("Salvar agora", key="btn_salvar_visao"):
            ok = salvar_visao_atual(nome_visao, desc_visao)
            if ok:
                st.sidebar.success("Visão salva! Já aparece na lista.")
                st.session_state["novo_nome_visao"] = ""
                st.session_state["novo_desc_visao"] = ""
            else:
                st.sidebar.error("Não foi possível salvar. Verifique se você já escolheu Tipo, X e Y.")

        st.sidebar.button("🔄 Limpar Visão", on_click=limpar_visao)

        # Schema/Tabela
        schemas = listar_schemas()
        if not schemas:
            st.error("Nenhum schema encontrado no banco.")
            # st.stop()  # DESATIVADO: não travar outras abas
        schema_default = "lake_zdw" if "lake_zdw" in schemas else schemas[0]
        if "schema_select" not in st.session_state:
            st.session_state["open_pending_schema"] = schema_default
        # --- OPEN_PUBLISHED_PENDING_APPLY (Streamlit safe) ---
        _pending_schema = st.session_state.pop("open_pending_schema", None)
        _pending_table  = st.session_state.pop("open_pending_table", None)

        if _pending_schema:
            st.session_state["schema_select"] = _pending_schema

        if _pending_table:
            st.session_state["tabela_select"] = _pending_table

        schema = st.sidebar.selectbox("Schema", schemas, key="schema_select")

        tabelas = listar_tabelas(schema)

        if not tabelas:

            st.warning("Não há tabelas nesse schema.")

            # st.stop()  # DESATIVADO: não travar outras abas
        tabela = st.sidebar.selectbox("Tabela", tabelas, key="tabela_select")
        st.sidebar.write("---")
        limite = st.sidebar.slider("Limite de linhas carregadas", 1000, 50000, 10000, step=1000)

        with st.spinner("Carregando dados..."):
            df = carregar_dados(schema, tabela, limit=limite)

            
            df = ares_cast_types_light(df)
            # --------- 🧠 Camada de Metadados (governança) ---------
            with st.expander("🧠 Sobre esta Tabela (metadados)", expanded=False):
                try:
                    meta = obter_metadados_tabela(schema, tabela)
                    colA, colB, colC, colD = st.columns(4)
                    colA.metric("Schema", meta.get("schema") or "-")
                    colB.metric("Tabela", meta.get("tabela") or "-")
                    colC.metric("Tipo", meta.get("table_type") or "-")
                    rk = meta.get("relkind")
                    rk_map = {'r':'TABLE','p':'PARTITIONED','v':'VIEW','m':'MVIEW','f':'FOREIGN','t':'TOAST','i':'INDEX'}
                    colD.metric("Relkind", rk_map.get(rk, rk or "-"))

                    linhas_est = meta.get("linhas_est")
                    bytes_total = meta.get("bytes_total")
                    c1, c2 = st.columns(2)
                    c1.metric("Linhas (estimativa)", f"{linhas_est:,}".replace(",",".") if isinstance(linhas_est,int) else "-")
                    if isinstance(bytes_total,int):
                        mb = bytes_total/1024/1024
                        c2.metric("Tamanho", f"{mb:.1f} MB")
                    else:
                        c2.metric("Tamanho", "-")

                    df_cols = meta.get("cols")
                    if df_cols is not None and not df_cols.empty:
                        try:
                            cols = df_cols['coluna'].astype(str).tolist() if 'coluna' in df_cols.columns else df_cols.columns.tolist()
                            badge, label, detalhes = classify_lgpd_risk(cols)
                            st.markdown(f"### {badge} {label}")
                            if detalhes:
                                st.caption(f"Campos relacionados: {', '.join(detalhes)}")
                        except Exception as e:
                            st.warning(f"LGPD Badge indisponível: {e}")
                        st.caption("Colunas / Tipos / Nulos")
                        st.dataframe(df_cols, use_container_width=True, height=260)
                    else:
                        st.info("Não foi possível listar colunas para este objeto.")
                except Exception as e:
                    st.warning(f"Metadados indisponíveis: {e}")

            with st.expander("📊 Insights da Tabela", expanded=False):
                try:
                    try:
                        df_base = df_filtrado
                    except NameError:
                        df_base = df
                    try:
                        ares_render_quality_score(st, df_base)
                    except Exception as err:
                        st.warning(f"Score de qualidade indisponível: {err}")

                    ins = calcular_insights_tabela(df_base)
                    c1, c2, c3 = st.columns(3)
                    c1.metric("Linhas (após filtros)", f"{ins.get('linhas', 0):,}".replace(",", "."))
                    c2.metric("Colunas", ins.get("colunas", 0))
                    c3.metric("Top nulos (colunas)", len([x for x in ins.get("nulos_top", []) if x[1] > 0]))

                    st.write("**Tipos detectados**")
                    st.write({
                        "Numéricas": len(ins.get("num", [])),
                        "Categóricas": len(ins.get("cat", [])),
                        "Datas (heurística)": len(ins.get("dt", [])),
                    })

                    if ins.get("nulos_top"):
                        st.write("**Colunas com mais valores nulos (top 5)**")
                        for col, pct in ins["nulos_top"]:
                            st.write(f"- `{col}`: **{pct*100:.1f}%** nulos")
                    else:
                        st.caption("Não foi possível calcular nulos (ou não há linhas).")

                    st.markdown("**Sugestão rápida**")
                    if ins.get("dt") and ins.get("num"):
                        st.info(f"Boa para **série temporal**: use `{ins['dt'][0]}` no eixo X e `{ins['num'][0]}` no Y.")
                    elif ins.get("cat") and ins.get("num"):
                        st.info(f"Boa para **comparação por categoria**: use `{ins['cat'][0]}` no X e `{ins['num'][0]}` no Y.")
                    else:
                        st.info("Tabela mais adequada para **consulta/inspeção** ou precisa de colunas numéricas/datas mais claras.")
                except Exception as e:
                    st.warning(f"Insights indisponíveis: {e}")

            with st.expander("📘 Dicionário de Dados", expanded=False):
                try:
                    # usa df_filtrado se existir; caso contrário, df
                    try:
                        df_base = df_filtrado
                    except NameError:
                        df_base = df

                    cA, cB, cC = st.columns(3)
                    amostra = cA.slider("Amostra (linhas) p/ estatísticas", 500, 20000, 5000, step=500, key="dd_sample_rows")
                    max_cols = cB.slider("Máx. colunas analisadas", 20, 300, 150, step=10, key="dd_max_cols")
                    ordenar = cC.selectbox("Ordenar por", ["% nulos (desc)", "coluna (A-Z)", "únicos (desc)"], key="dd_sort")

                    dd = gerar_dicionario_dados(df_base, sample_rows=int(amostra), top_cols=int(max_cols))

                    if dd.empty:
                        st.info("Sem dados para gerar dicionário (tabela vazia ou erro de leitura).")
                    else:
                        if ordenar == "coluna (A-Z)":
                            dd = dd.sort_values("coluna", ascending=True)
                        elif ordenar == "únicos (desc)":
                            dd = dd.sort_values("unicos_aprox", ascending=False)
                        else:
                            dd = dd.sort_values("%_nulos", ascending=False)

                        st.caption("✅ Únicos e exemplos são calculados em **amostra** (mais rápido e estável para tabelas grandes).")
                        st.dataframe(dd, use_container_width=True, height=420)

                        csv = dd.to_csv(index=False).encode("utf-8")
                        st.download_button("⬇️ Baixar CSV (dicionário)", data=csv, file_name="dicionario_dados.csv", mime="text/csv")
                except Exception as e:
                    st.warning(f"Dicionário indisponível: {e}")
            # ------------------------------------------------------
        # filtro básico (mantém compatível com seu app atual)
        df_filtrado = df

        st.subheader(f"Tabela: `{schema}.{tabela}`")
        st.caption(f"Mostrando até {limite} linhas (após filtro, se aplicado).")
        
        with st.expander("📤 Upload Excel/CSV (Análise Rápida)", expanded=False):
            up = st.file_uploader("Envie um arquivo .xlsx ou .csv (uso temporário, sem gravar no banco)", type=["xlsx", "csv"])
            if up is not None:
                ok, msg = ares_upload.validate_upload(up)
                if not ok:
                    st.error(msg)
                else:
                    try:
                        df_up = None
                        fname = (up.name or "").lower()

                        if fname.endswith(".xlsx"):
                            sheets = ares_upload.list_excel_sheets(up.getvalue())
                            sheet = st.selectbox("Aba (sheet) do Excel", sheets, index=0)
                            df_up = ares_upload.load_uploaded_dataframe(up, sheet_name=sheet)
                        else:
                            df_up = ares_upload.load_uploaded_dataframe(up)

                        st.caption(f"Arquivo carregado: **{up.name}** — linhas: **{len(df_up):,}** | colunas: **{len(df_up.columns)}**".replace(",", "."))

                        usar = st.checkbox("Usar esta planilha como fonte de dados nesta aba (temporário)", value=True)
                        st.dataframe(mask_df_visual(df_up).head(200), use_container_width=True)

                        if usar:
                            df = df_up
                            df_filtrado = df_up
                            st.success("Planilha definida como fonte temporária do BI Exploratório (não grava no Data Lake).")
                            # ✅ 1-clique: abrir a tabela recém-publicada
                            try:
                                _pub_schema = None
                                _pub_table = None
                                # tentativas de nomes comuns no código
                                if 'schema_dest' in locals(): _pub_schema = schema_dest
                                if 'table_name' in locals(): _pub_table = table_name
                                if _pub_schema is None and 'schema_pub' in locals(): _pub_schema = schema_pub
                                if _pub_table is None and 'table_pub' in locals(): _pub_table = table_pub
                                if _pub_schema and _pub_table:
                                    if st.button("📂 Abrir tabela publicada agora", key="btn_open_published_table"):
                                        # desativa demo para não confundir
                                        st.session_state["demo_ativo"] = False
                                        st.session_state["demo_df"] = None
                                        # seta seleção da sidebar (keys detectadas automaticamente)
                                        st.session_state["open_pending_schema"] = _pub_schema
                                        st.session_state["open_pending_table"] = _pub_table
                                        st.rerun()
                                        st.success(f"Abrindo: {_pub_schema}.{_pub_table}")
                                        st.rerun()
                                else:
                                    st.caption("ℹ️ Publicado, mas não consegui identificar automaticamente schema/tabela para abrir.")
                            except Exception as _e:
                                st.caption("ℹ️ Abrir tabela (1-clique) indisponível: " + str(_e))

                            # 📥 Publicar no Data Lake (com governança)
                            st.markdown("#### 📥 Publicar no Data Lake (com governança)")
                            st.caption("Publica a planilha em uma tabela do PostgreSQL e registra metadados em lake_meta.ares_upload_registry.")
                            _schema_dest = st.text_input("Schema destino", value="lake_upload", key="pub_schema_dest")
                            _default_tbl = (up.name.rsplit(".", 1)[0] if up is not None and getattr(up, "name", None) else "planilha_upload")
                            _table_dest = st.text_input("Nome da tabela destino", value=_default_tbl, key="pub_table_dest")
                            _mode = st.selectbox("Modo", ["replace (substituir)", "append (acrescentar)"], index=0, key="pub_mode")
                            _if_exists = "replace" if _mode.startswith("replace") else "append"
                            # --- ARES DEDUP (RÍGIDO) + VERSIONAMENTO (AVISO) ---
                            # Dedup real: content_fingerprint (mesmo conteúdo -> bloqueia)
                            # Versão:     schema_fingerprint  (mesma estrutura -> avisa possível nova versão)

                            _can_publish = True
                            _content_fp = None
                            _schema_fp = None
                            _dup = None
                            _family = None

                            try:
                                if 'engine' not in globals():
                                    st.error("Engine do banco não encontrado no app.py (variável 'engine').")
                                    _can_publish = False
                                else:
                                    _content_fp = compute_content_fingerprint(df_up)
                                    _schema_fp  = compute_schema_fingerprint(df_up)

                                    _dup = ares_registry_find_by_content_fp(engine, _content_fp)
                                    if _dup:
                                        _can_publish = False
                                        st.error(
                                            f"🚫 **Upload bloqueado (duplicado)** — este dataset já foi publicado em "
                                            f"**{_dup.get('schema_name')}.{_dup.get('table_name')}** em {_dup.get('created_at')}."
                                        )

                                        if st.button("📂 Abrir versão já publicada", key="btn_open_existing_dataset"):
                                            st.session_state["demo_ativo"] = False
                                            st.session_state["demo_df"] = None
                                            st.session_state["open_pending_schema"] = str(_dup.get("schema_name","")).strip()
                                            st.session_state["open_pending_table"]  = str(_dup.get("table_name","")).strip()
                                            st.rerun()

                                    else:
                                        _family = ares_registry_find_last_by_schema_fp(engine, _schema_fp)
                                        if _family:
                                            st.warning(
                                                f"🧩 **Possível nova versão** — a estrutura bate com um dataset anterior: "
                                                f"**{_family.get('schema_name')}.{_family.get('table_name')}** (última publicação em {_family.get('created_at')}). "
                                                f"Como o conteúdo mudou, este upload será aceito como **nova publicação**."
                                            )
                            except Exception as _e:
                                st.caption("ℹ️ Dedup/Versionamento indisponível: " + str(_e))
                                _can_publish = True  # não bloqueia por falha de heurística

                            if st.button("📥 Publicar agora", key="btn_publish_now", disabled=(not _can_publish)):

                                try:
                                    if 'engine' not in globals():
                                        st.error("Engine do banco não encontrado no app.py (variável 'engine').")
                                    else:
                                        _qs_pub = ares_quality_score(df_up) if 'ares_quality_score' in globals() else None
                                        _lgpd_pub = ares_publish.detect_lgpd_risk_by_columns(df_up.columns.tolist())
                                        res = ares_publish.publish_df(
                                            engine=engine,
                                            schema=_schema_dest,
                                            table=_table_dest,
                                            df=df_up,
                                            meta={
                                                "source": up.name if up is not None else "upload",
                                                "notes": "Upload via ARES (BI Exploratório)",
                                                "quality_score": _qs_pub,
                                                "lgpd_risk": _lgpd_pub,
                                            },
                                            if_exists=_if_exists
                                        )
                                        st.success("Publicado com sucesso: " + res.get("schema","") + "." + res.get("table",""))
                                        st.caption("Registry: " + res.get("registry",""))
                                        # grava fingerprints no registry (linha mais recente dessa tabela)
                                        try:
                                            ares_registry_update_fingerprints(
                                                engine=engine,
                                                schema_name=res.get("schema",""),
                                                table_name=res.get("table",""),
                                                content_fp=_content_fp,
                                                schema_fp=_schema_fp
                                            )
                                        except Exception as _e:
                                            st.caption("ℹ️ Não consegui gravar fingerprints no registry: " + str(_e))

                                except Exception as e:
                                    st.error("Falha ao publicar: " + str(e))

                    except Exception as err:
                        st.error("Falha ao ler a planilha/CSV: " + str(err))

        st.dataframe(mask_df_visual(df_filtrado).head(100))

        if df_filtrado.empty:
            st.warning("Sem dados.")
        st.markdown("---")

        # ============================
        # 📚 Publicações via CSV/Excel
        # ============================
        with st.expander("📚 Publicações via CSV/Excel (Data Lake)", expanded=True):
            st.caption("Tudo que foi publicado pelo ARES via upload (com botões 1-clique).")
            try:
                # lê as últimas 25 publicações
                _reg = pd.read_sql("""
                    select created_at, schema_name, table_name, rows, cols, source, notes, quality_score, lgpd_risk
                    from lake_meta.ares_upload_registry
                    order by created_at desc
                    limit 25
                """, engine)
                if _reg.empty:
                    st.info("Ainda não há publicações registradas.")
                else:
                    # tabela resumo
                    st.dataframe(_reg, use_container_width=True, height=220)
        
                    st.markdown("#### 🧭 Abrir publicado (1-clique)")
                    st.caption("Dica: **Abrir + Gráficos** já seleciona X/Y/Tipo sugeridos — você só clica em **Gerar**.")
        
                    for i, r in _reg.iterrows():
                        _schema = str(r.get("schema_name","")).strip()
                        _table = str(r.get("table_name","")).strip()
                        if not _schema or not _table:
                            continue
        
                        c1, c2, c3, c4 = st.columns([4, 2, 2, 2])
                        c1.write(f"**{_schema}.{_table}**")
                        c2.write(f"{int(r.get('rows',0) or 0)} linhas")
                        c3.write(f"LGPD: **{r.get('lgpd_risk','-')}**")
        
                        if c4.button("📂 Abrir", key=f"btn_pub_open_{i}"):
                            st.session_state["demo_ativo"] = False
                            st.session_state["demo_df"] = None
                            st.session_state["open_pending_schema"] = _schema
                            st.session_state["open_pending_table"] = _table
                            st.rerun()
                            st.session_state["jump_to_graph"] = False
                            st.success(f"Abrindo: {_schema}.{_table}")
                            st.rerun()
        
                        # botão extra: abrir + pré-configurar gráfico
                        if st.button("📈 Abrir + Gráficos", key=f"btn_pub_open_graph_{i}"):
                            st.session_state["demo_ativo"] = False
                            st.session_state["demo_df"] = None
                            st.session_state["open_pending_schema"] = _schema
                            st.session_state["open_pending_table"] = _table
                            st.rerun()
                            # sinaliza para aplicar sugestão automática (se existir no seu fluxo)
                            st.session_state["jump_to_graph"] = True
                            st.success(f"Abrindo (modo gráfico): {_schema}.{_table}")
                            st.rerun()
        
            except Exception as _e:
                st.warning("Lista de publicações indisponível: " + str(_e))
        st.subheader("Configuração do gráfico")
        with st.expander("🤖 Sugestão automática de gráfico", expanded=True):
            try:
                _df_base = df_filtrado if "df_filtrado" in locals() and df_filtrado is not None else df
                sug = sugerir_config_grafico(_df_base)
                if sug.get("tipo") and sug.get("x") and sug.get("y"):
                    st.markdown(f"**Sugestão:** Tipo = **{sug['tipo']}**, X = **{sug['x']}**, Y = **{', '.join(sug['y'])}**")
                    if sug.get("motivo"):
                        st.caption(sug["motivo"])
                    c1, c2 = st.columns([1, 2])
                    with c1:
                        if st.button("✅ Aplicar sugestão", key="btn_aplicar_sugestao"):
                            st.session_state["tipo_grafico_sel"] = sug["tipo"]
                            st.session_state["col_x_sel"] = sug["x"]
                            st.session_state["col_y_sel"] = sug["y"]
                            st.success("Sugestão aplicada! Role para baixo e veja o gráfico.")
                            st.rerun()
                    with c2:
                        st.info("Dica: a sugestão é heurística (IA leve). Você pode ajustar Tipo/X/Y a qualquer momento.")
                else:
                    st.warning("Não consegui sugerir (faltam colunas numéricas ou o dataset está vazio).")
            except Exception as e:
                st.warning(f"Insights indisponíveis: {e}")

        colunas = df_filtrado.columns.tolist()
        col_num = df_filtrado.select_dtypes(include=["number"]).columns.tolist()

        tipo_grafico = st.selectbox("Tipo de gráfico", ["Linha", "Barra", "Área", "Dispersão", "Pizza"], key="tipo_grafico_sel")
        col_x = st.selectbox("Coluna X (categorias, datas ou texto)", colunas, key="col_x_sel")

        if not col_num:
            st.error("Não há colunas numéricas para gerar gráfico.")
            # st.stop()  # DESATIVADO: não travar outras abas
        col_y = st.multiselect("Colunas Y (numéricas)", col_num, default=[col_num[0]], key="col_y_sel")
        if not col_y:
            st.warning("Selecione ao menos uma coluna Y.")
            # st.stop()  # DESATIVADO: não travar outras abas
        st.markdown("### Pré-visualização do gráfico")
        fig = None
        if tipo_grafico == "Linha":
            fig = px.line(df_filtrado, x=col_x, y=col_y)
        elif tipo_grafico == "Barra":
            fig = px.bar(df_filtrado, x=col_x, y=col_y, barmode="group")
        elif tipo_grafico == "Área":
            fig = px.area(df_filtrado, x=col_x, y=col_y)
        elif tipo_grafico == "Dispersão":
            fig = px.scatter(df_filtrado, x=col_x, y=col_y[0])
        elif tipo_grafico == "Pizza":
            fig = px.pie(df_filtrado, names=col_x, values=col_y[0])

        if fig is not None:
            
            with st.expander("📄 Relatório Executivo (PDF)", expanded=False):
                try:
                    _base = df_filtrado if 'df_filtrado' in locals() else df
                    _qs = ares_quality_score(_base) if 'ares_quality_score' in globals() else None

                    _lgpd = 'verde'
                    if 'df_dict' in locals() and df_dict is not None and 'Classificação' in getattr(df_dict, 'columns', []):
                        _lgpd = 'vermelho' if df_dict['Classificação'].astype(str).str.contains('LGPD', case=False, na=False).any() else 'verde'

                    sem = ares_semaforo_status(_qs, _lgpd)

                    bullets = []
                    try:
                        _chart_type = tipo_grafico if 'tipo_grafico' in locals() else ''
                        _x = col_x if 'col_x' in locals() else None
                        _y = col_y if 'col_y' in locals() else None
                        exp = ares_explain_chart(_base, _chart_type, _x, _y)
                        if exp.get('resumo'):
                            bullets.append(str(exp['resumo']))
                        for b in exp.get('bullets', [])[:6]:
                            bullets.append(str(b))
                    except Exception:
                        pass

                    _prev = mask_df_visual(_base).head(50) if 'mask_df_visual' in globals() else _base.head(50)

                    pdf_bytes = ares_pdf.build_exec_pdf_bytes(
                        titulo="ARES — Relatório Executivo",
                        fonte="BI Exploratório",
                        sem_emoji=sem.get('emoji', '🟡'),
                        sem_titulo=sem.get('titulo', 'ATENÇÃO'),
                        sem_msg=sem.get('mensagem', ''),
                        quality_score=_qs,
                        bullets=bullets,
                        df_preview=_prev,
                    )

                    st.download_button(
                        "⬇️ Baixar PDF executivo",
                        data=pdf_bytes,
                        file_name="ares_relatorio_executivo.pdf",
                        mime="application/pdf"
                    )
                except Exception as err:
                    st.error("Falha ao gerar PDF: " + str(err))

            st.plotly_chart(fig, use_container_width=True)

            st.markdown('### 🧠 Explicação automática do gráfico')
            try:
                _y_explain = col_y if 'col_y' in locals() else None
                _chart_type = tipo_grafico if 'tipo_grafico' in locals() else ''
                exp = ares_explain_chart(df_filtrado, _chart_type, col_x if 'col_x' in locals() else None, _y_explain)
                if exp.get('resumo'):
                    st.info(exp['resumo'])
                for b in exp.get('bullets', [])[:5]:
                    st.write('• ' + str(b))
            except Exception as err:
                st.caption('Explicação indisponível: ' + str(err))

        st.markdown("---")
        st.caption("Desenvolvido pelo NTI • AresTec • Ares Data Lake")

    # =========================
    # TAB 3 — GOVERNANÇA & LGPD
    # =========================
    with tab_gov:
        st.markdown("## 🧠 Governança & LGPD")
        st.caption("Classificação automática, risco LGPD e resumo executivo (modo corporativo)")

        # reaproveita seleção atual (sidebar)
        schema_g = st.session_state.get("schema_select")
        tabela_g = st.session_state.get("tabela_select")

        if not schema_g or not tabela_g:
            st.info("Selecione **Schema** e **Tabela** no menu lateral para analisar Governança & LGPD.")
        else:
            # carrega uma amostra (independente do BI estar aberto)
            with st.spinner("Analisando tabela para Governança & LGPD..."):
                try:
                    base_df = carregar_dados(schema_g, tabela_g, limit=5000)
                except Exception as e:
                    st.error(f"Falha ao carregar dados para governança: {e}")
                    base_df = None

            if base_df is not None and not base_df.empty:
                # dicionário de dados
                try:
                    if "gerar_dicionario_dados_inteligente" in globals():
                        df_dict = gerar_dicionario_dados_inteligente(base_df)
                    else:
                        df_dict = gerar_dicionario_dados(base_df)
                except Exception as e:
                    st.warning(f"Dicionário indisponível: {e}")
                    df_dict = None

                if df_dict is not None:
                    st.subheader("📘 Dicionário de Dados")
                    # compatível com Streamlit novo (evita warning futuro)
                    st.dataframe(df_dict, width="stretch")

                    # LGPD (heurística simples)
                    lgpd = False
                    if "Classificação" in df_dict.columns:
                        try:
                            lgpd = df_dict["Classificação"].astype(str).str.contains("LGPD", case=False, na=False).any()
                        except Exception:
                            lgpd = False

                    st.subheader("🧠 Classificação Inteligente")
                    if lgpd:
                        st.error("🔴 **LGPD detectado automaticamente**")
                        st.markdown(
                            "📌 **Risco Executivo:** esta tabela aparenta conter dados pessoais (diretos ou indiretos). "
                            "Recomenda-se restringir acesso, registrar finalidade de uso, e evitar exposição pública."
                        )
                    else:
                        st.success("🟢 Nenhum indício forte de dados pessoais sensíveis (LGPD) foi detectado automaticamente.")
                        st.markdown(
                            "📌 **Nota Executiva:** classificação automática sugere baixo risco LGPD, "
                            "mas recomenda-se validação humana para homologação."
                        )
            else:
                st.warning("Tabela vazia (ou sem linhas na amostra). Não foi possível gerar Governança & LGPD.")

    # =========================
    # 🧠 Governança & LGPD
    # =========================

    with tab_api:
        render_tab_conector_api(engine)

    with tab_api_direta:
        render_tab_api_direta(engine)

# API_DIRETA_TAB_HOOK_V2

# ============================
# 🌐 ARES — Conector API (Swagger/OpenAPI)
# (Adicionado de forma ISOLADA; não altera o fluxo core do upload/dedup.)
# Para ativar, chame: render_tab_conector_api(engine)
# ============================
def render_tab_conector_api(engine):
    import streamlit as st
    st.subheader("🌐 Conector API (Swagger/OpenAPI)")
    st.caption("Esta aba é exclusiva para APIs que possuem Swagger/OpenAPI (spec JSON).")
    st.info("✅ Se a sua API for um endpoint direto (ex.: TOTVS Framework / RealizaConsulta), use a aba **🔌 API Direta** ao lado.\n\n➡️ Assim evitamos conflitos e mantemos as integrações organizadas.")
    st.warning("⚠️ (Em andamento) Importação via OpenAPI/Swagger será finalizada aqui. Por enquanto, o fluxo funcional e prioritário é a aba **🔌 API Direta**.")
    st.text_input("URL do Swagger/OpenAPI", value=st.session_state.get("openapi_url",""), placeholder="https://.../swagger/v1/swagger.json")

def render_tab_api_direta(engine):
    import streamlit as st

    st.subheader("🔌 API Direta")
    st.caption("Use esta aba para endpoints diretos (sem Swagger/OpenAPI). Ex.: .../api/framework/v1/.../RealizaConsulta/...")

    # Form para evitar o 'Press Enter to apply'
    with st.form("api_direta_form_v1", clear_on_submit=False):
        url = st.text_input(
            "URL do endpoint (GET)",
            value=st.session_state.get("api_direta_url", ""),
            placeholder="http://.../api/framework/v1/.../RealizaConsulta/XXXX/0/S",
        )
        auth_mode = st.selectbox("Tipo de autenticação", ["none", "basic", "bearer"], index=1)

        user = ""
        pwd = ""
        token = ""

        if auth_mode == "basic":
            user = st.text_input("Usuário", value=st.session_state.get("api_direta_user", ""), placeholder="dw")
            pwd = st.text_input("Senha", type="password", value=st.session_state.get("api_direta_pwd", ""), placeholder="********")
        elif auth_mode == "bearer":
            token = st.text_input("Bearer Token", type="password", value=st.session_state.get("api_direta_token", ""), placeholder="cole o token")

        apply_btn = st.form_submit_button("✅ Aplicar")

    if apply_btn:
        st.session_state["api_direta_url"] = url
        st.session_state["api_direta_user"] = user
        st.session_state["api_direta_pwd"] = pwd
        st.session_state["api_direta_token"] = token
        st.success("Aplicado ✅ (URL/credenciais ficaram na sessão)")

    # Sempre lê da sessão (estável)
    url = st.session_state.get("api_direta_url", url)
    user = st.session_state.get("api_direta_user", user)
    pwd = st.session_state.get("api_direta_pwd", pwd)
    token = st.session_state.get("api_direta_token", token)

    colA, colB, colC = st.columns(3)
    with colA:
        btn_preview = st.button("▶️ Preview API", use_container_width=True)
    with colB:
        btn_import = st.button('📥 Importar p/ sessão (api_df_raw)', use_container_width=True, key='k_api_direta_import_v1')
    with colC:
        btn_publish = st.button("🚀 Publicar no Data Lake (lake_api)", use_container_width=True)

    n_preview = st.slider('Linhas de preview', 5, 200, 25, 5, key='k_api_direta_n_preview_v1')
    table_name = st.text_input("Nome da tabela destino (schema lake_api)", value="api_direta_dataset")

    def _fetch_df(_url: str):
        import requests
        import pandas as pd

        headers = {"Accept": "application/json"}
        kwargs = {"headers": dict(headers), "timeout": 180}

        if auth_mode == "basic":
            from requests.auth import HTTPBasicAuth
            kwargs["auth"] = HTTPBasicAuth(user or "", pwd or "")
        elif auth_mode == "bearer":
            kwargs["headers"]["Authorization"] = "Bearer " + (token or "")

        r = requests.get(_url, **kwargs)
        r.raise_for_status()
        j = r.json()

        # Normalizações comuns
        if isinstance(j, list):
            return pd.json_normalize(j)

        if isinstance(j, dict):
            for k in ("data", "items", "value", "result", "results", "rows"):
                v = j.get(k)
                if isinstance(v, list):
                    return pd.json_normalize(v)
            return pd.json_normalize(j)

        return pd.json_normalize({"value": j})

    if btn_preview or btn_import or btn_publish:
        if not url:
            st.warning("Informe a URL do endpoint.")
            st.stop()

        try:
            df = _fetch_df(url)
            st.session_state["api_direta_df"] = df
            st.success(f"✅ OK: {len(df)} linhas, {len(df.columns)} colunas")
            st.dataframe(df.head(n_preview), use_container_width=True)
        except Exception as e:
            st.error(f"Falha ao ler API Direta: {e}")
            st.stop()

    if btn_import:
        st.session_state["api_df_raw"] = st.session_state.get("api_direta_df")
        st.success("📥 Importado para sessão como api_df_raw (agora você pode ir em BI Exploratório e usar).")

    if btn_publish:
        dfp = st.session_state.get("api_direta_df")
        if dfp is None or getattr(dfp, "empty", True):
            st.warning("Sem DataFrame. Rode o Preview primeiro.")
            st.stop()

        # Publica somente se a função existir no app (mantém compatibilidade)
        if "publish_api_dataframe" in globals():
            try:
                res = publish_api_dataframe(engine, dfp, table_name, schema="lake_api")
                st.success("🚀 Publicado no Data Lake (lake_api).")
                st.json(res)
            except Exception as e:
                st.error(f"Falha ao publicar: {e}")
        else:
            st.error("publish_api_dataframe não está disponível neste app.py (função não encontrada).")

# ============================
# 🔌 API Direta — Publicação no Data Lake (schema lake_api)
# ============================
def publish_api_dataframe(engine, df, table_name: str, schema: str = "lake_api", if_exists: str = "replace"):
    """
    Publica um DataFrame no Postgres (Data Lake) em schema lake_api.
    - Garante schema existente
    - Sanitiza nome da tabela
    - Usa to_sql com chunksize/method=multi
    """
    import re
    import pandas as pd
    from sqlalchemy import text

    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        raise ValueError("DataFrame vazio (nada para publicar).")

    name = (table_name or "").strip().lower()
    name = re.sub(r"[^a-z0-9_]+", "_", name)
    name = re.sub(r"_+", "_", name).strip("_")
    if not name:
        raise ValueError("Nome da tabela inválido.")

    # Garante schema lake_api
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))

    # Publica
    df.to_sql(
        name,
        engine,
        schema=schema,
        if_exists=if_exists,     # replace | append | fail
        index=False,
        chunksize=10000,
        method="multi",
    )
    return {"schema": schema, "table": name, "rows": int(len(df)), "cols": int(len(df.columns))}

if __name__ == "__main__":
    main()
