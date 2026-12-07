"""Gaio DataOS: puxa os arquivos do repositorio privado luan238/clima (Releases) para tabelas.

Tabelas (todas as colunas em texto, padrao do create_df do Gaio):
  clima_c1_municipios  codigo IBGE, nome, UF, latitude, longitude (5.571 linhas)
  clima_c2_historico   observado diario desde 2010: cod_ibge, data, tmax, tmin, chuva (CPTEC MERGE/SAMeT)
  clima_c3_previsao    previsao 0-90 dias por modelo: cod_ibge, data, modelo, rodada, lead_dias, tmax, tmin, chuva
                       modelos: IFS, AIFS, GFS, GEFS, CFS, SEAS5 e CONSENSO

1a execucao: carrega o historico inteiro (2010 em diante, ~35 milhoes de linhas; demora).
Depois, todo dia: troca a previsao inteira e regrava so os ultimos 30 dias do historico.
Agende no Gaio para rodar depois das 08h (o GitHub publica por volta das 07h).
"""
import io, sys, subprocess, traceback, datetime as dt
import pandas as pd, requests

try:                                            # leitor de Parquet; instala se o Gaio nao tiver
    import pyarrow  # noqa: F401
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pyarrow"], check=False)

TOKEN = "COLE_AQUI_O_TOKEN_DO_GITHUB"      # fine-grained token: so o repo clima, permissao Contents = Read
REPO = "luan238/clima"
T_MUN, T_HIST, T_PREV = "clima_c1_municipios", "clima_c2_historico", "clima_c3_previsao"
LOTE = 500_000
DIAS_RECENTES = 30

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
    return pd.read_parquet(io.BytesIO(r.content))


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
        df[c] = df[c].astype(str).where(df[c].notna(), None)
    return df


def gravar(tabela, df):
    df = texto(df)
    if not existe(tabela):
        bucket.create_df(tabela, df.head(1000))
        df = df.iloc[1000:]
    for i in range(0, len(df), LOTE):
        bucket.insert_df(tabela, df.iloc[i:i + LOTE])


def substituir(tabela, df):
    if existe(tabela):
        _sql(f"TRUNCATE TABLE {tabela}")
    gravar(tabela, df)


# ---------------------------------------------------------------- principal
_RODOU = False


def gaio_main():
    global _RODOU
    if _RODOU:            # o Gaio pode chamar de novo: roda uma vez so
        return
    _RODOU = True
    try:
        _executar()
    except Exception:
        print("[ERRO]", traceback.format_exc(), flush=True)
        raise


def _executar():
    # municipios (so na primeira vez)
    if not existe(T_MUN):
        gravar(T_MUN, ler_arquivo_repo("dados/municipios.csv"))
        print("municipios gravados", flush=True)

    # historico
    hist = arquivos("historico")
    anos = sorted(n for n in hist if n.startswith("historico_"))
    if not anos:
        print("[AVISO] sem historico; rode 'Historico (carga inicial)' no GitHub", flush=True)
    elif not existe(T_HIST):
        for n in anos:                                   # carga inicial completa
            df = ler_parquet(hist[n]); gravar(T_HIST, df)
            print(n, len(df), "linhas", flush=True)
    else:
        corte = (dt.date.today() - dt.timedelta(days=DIAS_RECENTES)).isoformat()
        partes = [ler_parquet(hist[n]) for n in anos[-2:]]
        df = pd.concat(partes)
        df = df[pd.to_datetime(df["data"]) >= pd.Timestamp(corte)]
        _sql(f"ALTER TABLE {T_HIST} DELETE WHERE data >= '{corte}' SETTINGS mutations_sync = 2")
        gravar(T_HIST, df)
        print("historico recente:", len(df), "linhas desde", corte, flush=True)

    # previsao (troca inteira)
    a = arquivos("previsao")
    if "previsao_modelos.parquet" not in a:
        print("[AVISO] sem previsao; rode 'Previsao diaria' no GitHub", flush=True)
        return
    prev = ler_parquet(a["previsao_modelos.parquet"])
    substituir(T_PREV, prev)
    print("previsao:", len(prev), "linhas", prev.groupby("modelo").size().to_dict(), flush=True)


gaio_main()
