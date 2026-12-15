"""previsao_fazenda  -  Gaio DataOS
Alimenta o painel "Previsão na Fazenda" (previsão no ponto exato, com correção de altitude)
a partir dos arquivos do repositório luan238/clima.

Tabelas:
  T1_NOAA_ECMWF_previsao_grade    1 linha por ponto da grade de 0,25 grau do Brasil (12.147 pontos):
                                  séries diárias em texto (dia 0 = hoje) do NOAA GFS (0-15 dias)
                                  e do ECMWF SEAS5 controle/média (0-90 dias). Refeita todo dia.
  T2_COPERNICUS_altitude_grade    relevo Copernicus DEM 90 m, média a cada ~1,8 km (2.400 linhas).
                                  Gravada só na primeira execução (não muda).
  T3_CPTEC_mapa_previsao          endereço do mapa de chuva acumulada do CPTEC (BAM, 7 e 10 dias) da rodada
                                  mais recente que está OK (o CPTEC às vezes publica a imagem em branco).

O painel também usa as tabelas ibge_municipios e clima_c4_hist_anual (do historico_clima_brasil).
Agende todo dia depois das 08h (o GitHub publica a previsão por volta das 07h).
"""
import io, sys, subprocess, traceback
import pandas as pd, requests

try:                                            # leitor de Parquet; instala se o Gaio não tiver
    import pyarrow  # noqa: F401
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pyarrow"], check=False)

TOKEN = "COLE_AQUI_O_TOKEN_DO_GITHUB"      # fine-grained token: só o repo clima, permissão Contents = Read
REPO = "luan238/clima"
T_GRADE = "T1_NOAA_ECMWF_previsao_grade"
T_ALT = "T2_COPERNICUS_altitude_grade"
T_BAM = "T3_CPTEC_mapa_previsao"
LOTE = 5_000

API = f"https://api.github.com/repos/{REPO}"
CAB = {"Authorization": f"Bearer {TOKEN}", "X-GitHub-Api-Version": "2022-11-28"}


def _parquet(conteudo):
    import pyarrow.parquet as pq        # lê com o pyarrow direto (evita conflito de versões do pandas)
    t = pq.read_table(io.BytesIO(conteudo))
    return pd.DataFrame({c: t.column(c).to_numpy(zero_copy_only=False) for c in t.column_names})


def asset(tag, nome):
    r = requests.get(f"{API}/releases/tags/{tag}", headers=CAB, timeout=60)
    if r.status_code == 401:
        raise RuntimeError("Token do GitHub inválido ou expirado")
    r.raise_for_status()
    url = {a["name"]: a["url"] for a in r.json()["assets"]}.get(nome)
    if not url:
        raise RuntimeError(f"'{nome}' ainda não está no release '{tag}' (rode a Previsão diária no GitHub)")
    r = requests.get(url, headers={**CAB, "Accept": "application/octet-stream"}, timeout=600)
    r.raise_for_status()
    return _parquet(r.content)


def arquivo_repo(caminho):
    r = requests.get(f"{API}/contents/{caminho}", headers={**CAB, "Accept": "application/vnd.github.raw"}, timeout=300)
    r.raise_for_status()
    return _parquet(r.content)


def _sql(cmd):
    ultimo = None
    for metodo in ("command", "execute", "query", "query_df"):
        f = getattr(bucket, metodo, None)
        if f:
            try:
                return f(cmd)
            except Exception as e:
                ultimo = e
    raise RuntimeError(f"não consegui executar: {cmd} ({ultimo})")


def existe(tabela):
    try:
        bucket.query_df(f"SELECT 1 FROM {tabela} LIMIT 1")
        return True
    except Exception:
        return False


def contar(tabela):
    try:
        return int(pd.to_numeric(bucket.query_df(f"SELECT count() AS n FROM {tabela}")["n"]).iloc[0])
    except Exception:
        return 0


def gravar(tabela, df, substituir=True):
    df = df.copy()
    for c in df.columns:
        df[c] = df[c].astype(str).where(df[c].notna(), None)
    if existe(tabela):
        if substituir:
            _sql(f"TRUNCATE TABLE {tabela}")
    else:
        bucket.create_df(tabela, df.head(100))   # o create_df só cria a tabela: as linhas vão todas no insert
    for i in range(0, len(df), LOTE):
        bucket.insert_df(tabela, df.iloc[i:i + LOTE])
    print(f"{tabela}: {len(df)} linhas", flush=True)


def mapas_bam():
    """Acha, para 7 e 10 dias, a rodada mais recente do mapa BAM do CPTEC que não veio em branco.
    Imagem boa tem ~1 MB; a imagem em branco que o CPTEC às vezes publica tem poucos KB."""
    import datetime as dt
    hoje = dt.datetime.utcnow().date()
    linhas = []
    for dias, horas in ((7, 168), (10, 240)):
        for atraso in range(4):
            d = hoje - dt.timedelta(days=atraso)
            url = (f"https://s1.cptec.inpe.br/grafico/Modelos/Global_BAM/pn/prec_acum/{d:%Y/%m/%d}/00/"
                   f"Global_BAM_prec_acum_bra_{d:%Y%m%d}00z_{horas:03d}z.png")
            try:
                r = requests.get(url, timeout=60)
                ok = r.status_code == 200 and "image" in r.headers.get("content-type", "") and len(r.content) > 100_000
            except Exception:
                ok = False
            if ok:
                linhas.append({"dias": dias, "rodada": f"{d:%Y-%m-%d}", "url": url})
                break
            print(f"mapa BAM {dias} dias da rodada {d} indisponível ou em branco", flush=True)
    if linhas:
        gravar(T_BAM, pd.DataFrame(linhas))
        print("mapas BAM:", {l["dias"]: l["rodada"] for l in linhas}, flush=True)


def _executar():
    # relevo: fixo, grava só uma vez (ou se estiver incompleto)
    if contar(T_ALT) < 2400:
        gravar(T_ALT, arquivo_repo("dados/altitude.parquet"))
    # previsão na grade: todo dia
    g = asset("previsao", "previsao_grade.parquet")
    gravar(T_GRADE, g)
    print("previsão de", g["data_ini"].iloc[0], "| GFS", g["rodada_gfs"].iloc[0], "| SEAS5", g["rodada_seas5"].iloc[0], flush=True)
    try:
        mapas_bam()
    except Exception as e:                       # não deixa o mapa do CPTEC atrapalhar a previsão
        print("[AVISO] mapas BAM:", e, flush=True)
    print("pronto", flush=True)


# O Gaio já coloca este código dentro da função gaio_main dele: basta executar.
try:
    _executar()
except Exception:
    print("[ERRO]", traceback.format_exc(), flush=True)
    raise
