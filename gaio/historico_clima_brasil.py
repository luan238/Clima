"""historico_clima_brasil  -  Gaio DataOS
Alimenta o Painel de Clima (principal) com o historico CPTEC/INPE (chuva MERGE, maxima/minima SAMeT)
de todos os municipios do Brasil desde 2010, a partir dos arquivos do repositorio luan238/clima.

Tabelas:
  clima_c1_municipios   codigo IBGE, nome, UF, latitude, longitude (5.571 linhas)
  clima_c4_hist_anual   1 linha por ano para cada municipio, estado ("UF:MG") e Brasil ("BR"),
                        com os valores diarios de chuva/tmax/tmin separados por virgula (dia 1 = 1o de janeiro)

1a execucao: grava todos os anos (se o Gaio cortar pelo tempo, rode de novo: continua de onde parou).
Depois, todo dia: so refaz o ano atual. Agende para depois das 08h.
"""
import io, sys, subprocess, traceback, datetime as dt
import numpy as np, pandas as pd, requests

try:                                            # leitor de Parquet; instala se o Gaio nao tiver
    import pyarrow  # noqa: F401
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pyarrow"], check=False)

TOKEN = "COLE_AQUI_O_TOKEN_DO_GITHUB"      # fine-grained token: so o repo clima, permissao Contents = Read
REPO = "luan238/clima"
T_MUN = "clima_c1_municipios"
T_PACK = "clima_c4_hist_anual"
LOTE = 500_000
MAX_MINUTOS = 25          # para antes do limite de tempo do Gaio; a proxima execucao continua
INICIO = dt.datetime.now()

API = f"https://api.github.com/repos/{REPO}"
CAB = {"Authorization": f"Bearer {TOKEN}", "X-GitHub-Api-Version": "2022-11-28"}


# ---------------------------------------------------------------- GitHub
def arquivos(tag):
    r = requests.get(f"{API}/releases/tags/{tag}", headers=CAB, timeout=60)
    if r.status_code == 404:
        print(f"[AVISO] Release '{tag}' ainda nao existe no GitHub", flush=True)
        return {}
    if r.status_code == 401:
        raise RuntimeError("Token do GitHub invalido ou expirado")
    r.raise_for_status()
    return {a["name"]: a["url"] for a in r.json()["assets"]}


def ler_parquet(url_asset):
    r = requests.get(url_asset, headers={**CAB, "Accept": "application/octet-stream"}, timeout=600)
    r.raise_for_status()
    # le com o pyarrow direto (o pd.read_parquet quebra quando as versoes do pandas e do pyarrow nao combinam)
    import pyarrow.parquet as pq
    t = pq.read_table(io.BytesIO(r.content))
    return pd.DataFrame({c: t.column(c).to_numpy(zero_copy_only=False) for c in t.column_names})


def ler_arquivo_repo(caminho):
    r = requests.get(f"{API}/contents/{caminho}", headers={**CAB, "Accept": "application/vnd.github.raw"}, timeout=60)
    r.raise_for_status()
    return pd.read_csv(io.StringIO(r.text))


# ---------------------------------------------------------------- Gaio
def _sql(cmd):
    ultimo = None
    for metodo in ("command", "execute", "query", "query_df"):
        f = getattr(bucket, metodo, None)
        if f:
            try:
                return f(cmd)
            except Exception as e:
                ultimo = e
    raise RuntimeError(f"nao consegui executar: {cmd} ({ultimo})")


def existe(tabela):
    try:
        bucket.query_df(f"SELECT 1 FROM {tabela} LIMIT 1")
        return True
    except Exception:
        return False


def texto(df):
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = df[c].dt.strftime("%Y-%m-%d").where(df[c].notna(), None)
        else:
            df[c] = df[c].astype(str).where(df[c].notna(), None)
    return df


def gravar(tabela, df):
    df = texto(df)
    if not existe(tabela):
        bucket.create_df(tabela, df.head(1000))   # o create_df so cria a tabela: as linhas vao todas no insert
    for i in range(0, len(df), LOTE):
        bucket.insert_df(tabela, df.iloc[i:i + LOTE])


def substituir(tabela, df):
    if existe(tabela):
        _sql(f"TRUNCATE TABLE {tabela}")
    gravar(tabela, df)


# ---------------------------------------------------------------- historico empacotado (painel rapido)
def _texto_serie(grade):
    """grade: array (linhas, dias) -> uma string por linha, valores com 1 casa, vazio = sem dado."""
    s = np.char.mod("%.1f", np.nan_to_num(grade, nan=0.0))
    s = np.where(np.isnan(grade), "", s)
    return [",".join(l) for l in s]


def empacotar(df, ano):
    """df do ano (cod_ibge, uf, data, tmax, tmin, chuva) -> linhas (chave, uf, ano, dias, chuva, tmax, tmin)."""
    df = df.copy()
    df["data"] = pd.to_datetime(df["data"])
    datas = pd.date_range(f"{ano}-01-01", df["data"].max())
    partes = []

    def bloco(g, chaves, ufs):
        out = pd.DataFrame({"chave": chaves, "uf": ufs, "ano": str(ano), "dias": str(len(datas))})
        for v in ("chuva", "tmax", "tmin"):
            grade = g[v].unstack("data").reindex(index=chaves_idx(g), columns=datas).to_numpy(dtype=float)
            out[v] = _texto_serie(grade)
        return out

    chaves_idx = lambda g: g.index.get_level_values(0).unique()
    # municipios
    g = df.set_index(["cod_ibge", "data"])[["chuva", "tmax", "tmin"]].astype(float)
    cods = chaves_idx(g)
    uf_cod = df.drop_duplicates("cod_ibge").set_index("cod_ibge")["uf"].reindex(cods)
    partes.append(bloco(g, [str(c) for c in cods], list(uf_cod)))
    # media de cada estado
    g = df.groupby(["uf", "data"])[["chuva", "tmax", "tmin"]].mean()
    ufs = list(chaves_idx(g))
    partes.append(bloco(g, ["UF:" + u for u in ufs], ufs))
    # media do Brasil
    g = df.assign(k="BR").groupby(["k", "data"])[["chuva", "tmax", "tmin"]].mean()
    partes.append(bloco(g, ["BR"], ["BR"]))
    return pd.concat(partes, ignore_index=True)


def contar(tabela):
    try:
        return int(pd.to_numeric(bucket.query_df(f"SELECT count() AS n FROM {tabela}")["n"]).iloc[0])
    except Exception:
        return 0


def tem_coluna(tabela, coluna):
    try:
        bucket.query_df(f"SELECT {coluna} FROM {tabela} LIMIT 1")
        return True
    except Exception:
        return False


def _executar():
    mun = ler_arquivo_repo("dados/municipios.csv")
    uf_de = dict(zip(mun["codigo_ibge"].astype(int), mun["uf"]))

    def com_uf(df):
        df = df.copy()
        df.insert(1, "uf", df["cod_ibge"].astype(int).map(uf_de))
        return df

    # municipios (refaz se estiver incompleta)
    if not existe(T_MUN) or contar(T_MUN) < len(mun):
        if existe(T_MUN):
            _sql(f"TRUNCATE TABLE {T_MUN}")
        gravar(T_MUN, mun)
        print("municipios gravados:", len(mun), flush=True)

    hist = arquivos("historico")
    anos = sorted(n for n in hist if n.startswith("historico_"))
    if not anos:
        print("[AVISO] sem historico no GitHub; rode 'Historico (carga inicial)' no GitHub", flush=True)
        return

    cont4 = {}
    if existe(T_PACK):
        c = bucket.query_df(f"SELECT ano, count() AS n FROM {T_PACK} GROUP BY ano")
        cont4 = dict(zip(c["ano"].astype(str), pd.to_numeric(c["n"])))
    esperado = len(mun) + mun["uf"].nunique() + 1
    ano_atual = str(dt.date.today().year)
    pendentes = []
    for n in anos:
        ano = n[10:14]
        if ano != ano_atual and cont4.get(ano, 0) >= esperado:
            continue
        if (dt.datetime.now() - INICIO).total_seconds() > MAX_MINUTOS * 60:
            pendentes.append(ano); continue
        pacote = empacotar(com_uf(ler_parquet(hist[n])), int(ano))
        if existe(T_PACK):
            _sql(f"ALTER TABLE {T_PACK} DELETE WHERE ano = '{ano}' SETTINGS mutations_sync = 2")
        gravar(T_PACK, pacote)
        print(f"{T_PACK} {ano}: {len(pacote)} linhas", flush=True)
    if pendentes:
        print(f"[AVISO] {T_PACK} incompleta: faltam {pendentes}. Rode de novo para continuar.", flush=True)

    print("pronto", flush=True)


# O Gaio ja coloca este codigo dentro da funcao gaio_main dele: basta executar.
try:
    _executar()
except Exception:
    print("[ERRO]", traceback.format_exc(), flush=True)
    raise
