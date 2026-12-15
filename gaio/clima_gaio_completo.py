"""clima_gaio_completo  -  Gaio DataOS
Atualiza TODO DIA, direto das fontes oficiais e sem passar pelo GitHub, os dados do Painel de Clima:

  1. Previsão NOAA GFS (até 15 dias) nos 12.147 pontos da grade de 0,25 grau do Brasil
     -> tabela T1_NOAA_ECMWF_previsao_grade (colunas gfs_*; usada pela aba "Previsão Personalizada").
        As colunas do SEAS5 (ctrl_*, s5_chuva), se existirem, são mantidas como estão.
  2. Histórico observado CPTEC (MERGE = chuva, SAMeT = máxima e mínima) desde 2010
     -> tabela clima_c4_hist_anual. Na primeira vez monta os anos que faltam (em partes de até 20 min:
        rode de novo até não aparecer mais o aviso "ainda faltam"); depois refaz só os últimos 20 dias.

Usa o que já está no Gaio: T1_NOAA_ECMWF_previsao_grade (lista de pontos), ibge_municipios e
clima_c4_hist_anual (anos anteriores, que não mudam). T2_COPERNICUS_altitude_grade é fixa.
Agende todo dia depois das 07h (a rodada 00Z do GFS fica completa por volta das 03h-04h de Brasília).
Tempo esperado: 2 a 5 minutos.
"""
import sys, re, io, time, subprocess, tempfile, traceback, datetime as dt
from concurrent.futures import ThreadPoolExecutor

T_GRADE = "T1_NOAA_ECMWF_previsao_grade"
T_PACK = "clima_c4_hist_anual"
T_MUN = "ibge_municipios"
DIAS_HIST = 20                   # dias recentes refeitos do CPTEC a cada execução
ANO_INICIAL = 2010               # início do histórico
MAX_MINUTOS = 50                 # tempo máximo de carga do histórico por execução (o que faltar continua na próxima)
MAX_LACUNAS = 120                # dias faltando que cada execução tenta completar
FUSO_H = -3                      # dia local = horário de Brasília
CPTEC = "https://ftp.cptec.inpe.br/modelos/tempo"
GFS = "https://noaa-gfs-bdp-pds.s3.amazonaws.com"
INICIO = time.time()


def log(*a):
    print(f"[{time.time() - INICIO:5.0f}s]", *a, flush=True)


def instalar():
    falta = []
    for mod, pip in (("eccodes", "eccodes eccodeslib"), ("h5py", "h5py"), ("scipy", "scipy"), ("pyarrow", "pyarrow")):
        try:
            __import__(mod)
        except Exception:
            falta += pip.split()
    if falta:
        log("instalando", " ".join(falta))
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", *falta], check=False)


instalar()
import numpy as np, pandas as pd, requests, eccodes, h5py   # noqa: E402
from scipy.spatial import cKDTree                            # noqa: E402

SESSAO = requests.Session()


def baixar(url, ini=None, fim=None, tentativas=3):
    h = {"Range": f"bytes={ini}-{fim}"} if ini is not None else {}
    for t in range(tentativas):
        try:
            r = SESSAO.get(url, headers=h, timeout=120)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content
        except Exception:
            if t == tentativas - 1:
                raise
            time.sleep(2 + 3 * t)


def paralelo(f, itens, n=12):
    with ThreadPoolExecutor(n) as ex:
        return list(ex.map(f, itens))


# ------------------------------------------------------------------ Gaio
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


def ler(sql):
    return bucket.query_df(sql)


def gravar(tabela, df, apagar_sql=None):
    df = df.copy()
    for c in df.columns:
        df[c] = df[c].astype(str).where(df[c].notna(), None)
    try:
        ler(f"SELECT 1 FROM {tabela} LIMIT 1"); existe = True
    except Exception:
        existe = False
    if existe:
        _sql(apagar_sql or f"TRUNCATE TABLE {tabela}")
    else:
        bucket.create_df(tabela, df.head(100))     # o create_df só cria a tabela: as linhas vão todas no insert
    for i in range(0, len(df), 5000):
        bucket.insert_df(tabela, df.iloc[i:i + 5000])


def texto(m):
    """matriz [pontos, dias] -> textos '12.3,,4.5' (vazio = sem dado)."""
    s = np.char.mod("%.1f", np.nan_to_num(m, nan=0.0))
    return [",".join(l) for l in np.where(np.isnan(m), "", s)]


def numeros(txt, n):
    out = np.full(n, np.nan)
    if txt:
        v = [float(x) if x not in ("", "nan") else np.nan for x in str(txt).split(",")[:n]]
        out[:len(v)] = v
    return out


# ------------------------------------------------------------------ 1. previsão GFS na grade
def previsao_gfs():
    g = ler(f"SELECT * FROM {T_GRADE}")
    if g.empty:
        raise RuntimeError(f"{T_GRADE} vazia: rode antes o Python previsao_fazenda uma vez (cria a lista de pontos)")
    lat = pd.to_numeric(g["lat"]).to_numpy(); lon = pd.to_numeric(g["lon"]).to_numpy()
    il = np.rint((90 - lat) * 4).astype(int); jl = np.rint((lon % 360) * 4).astype(int)   # nós da grade 0,25 do GFS
    n = len(g)

    rodada = None
    for atraso in (0, 1):
        d = (dt.datetime.utcnow() - dt.timedelta(days=atraso)).strftime("%Y%m%d")
        if baixar(f"{GFS}/gfs.{d}/00/atmos/gfs.t00z.pgrb2.0p25.f384.idx"):
            rodada = d; break
    if not rodada:
        raise RuntimeError("rodada do GFS ainda não publicada")
    base_url = f"{GFS}/gfs.{rodada}/00/atmos/gfs.t00z.pgrb2.0p25.f"

    def arquivo(h):
        idx = baixar(f"{base_url}{h:03d}.idx")
        if not idx:
            return []
        linhas = idx.decode().splitlines(); regs = []
        for k, l in enumerate(linhas):
            p = l.split(":")
            desc = ":".join(p[3:])
            m = re.search(r"(\d+)-(\d+) hour", desc)
            if not m:
                continue
            a, b = int(m.group(1)), int(m.group(2))
            if desc.startswith("TMAX:2 m above ground"):
                var = "tmax"
            elif desc.startswith("TMIN:2 m above ground"):
                var = "tmin"
            elif desc.startswith("APCP:surface") and b - a == 6:
                var = "chuva"
            else:
                continue
            fim = int(linhas[k + 1].split(":")[1]) - 1 if k + 1 < len(linhas) else None
            msg = baixar(f"{base_url}{h:03d}", int(p[1]), "" if fim is None else fim)
            hd = eccodes.codes_new_from_message(msg)
            ni, nj = eccodes.codes_get(hd, "Nj"), eccodes.codes_get(hd, "Ni")
            v = eccodes.codes_get_values(hd).reshape(ni, nj); eccodes.codes_release(hd)
            regs.append((var, a, b, v[il, jl].astype(np.float64)))
        return regs

    regs = [r for lst in paralelo(arquivo, range(6, 385, 6), 16) for r in lst]
    log(f"GFS {rodada}: {len(regs)} campos baixados")

    # dia local (Brasília): máxima/mínima pelo meio do intervalo; chuva dividida nas meias-noites (dia precisa de 23 h)
    base = pd.Timestamp(rodada) + pd.Timedelta(hours=FUSO_H)
    tx, tn, ch, horas = {}, {}, {}, {}
    for var, a, b, v in regs:
        if var in ("tmax", "tmin"):
            if np.nanmean(v) > 150:
                v = v - 273.15
            d = (base + pd.Timedelta(hours=(a + b) / 2)).normalize()
            alvo = tx if var == "tmax" else tn
            alvo[d] = (np.fmax if var == "tmax" else np.fmin)(alvo.get(d, np.full(n, np.nan)), v)
        else:
            v = np.clip(v, 0, None)
            ia, ib = base + pd.Timedelta(hours=a), base + pd.Timedelta(hours=b)
            x = ia
            while x < ib:
                c = min(ib, x.normalize() + pd.Timedelta(days=1)); d = x.normalize()
                ch[d] = ch.get(d, 0) + v * ((c - x) / (ib - ia))
                horas[d] = horas.get(d, 0) + (c - x).total_seconds() / 3600
                x = c
    hoje = pd.Timestamp((dt.datetime.utcnow() + dt.timedelta(hours=FUSO_H)).date())
    M = {k: np.full((n, 16), np.nan) for k in ("tmax", "tmin", "chuva")}
    for d in sorted(set(tx) | set(tn) | set(ch)):
        k = (d - hoje).days
        if not 0 <= k < 16 or horas.get(d, 0) < 23:          # dia incompleto no começo/fim da rodada: fica vazio
            continue
        M["tmax"][:, k] = tx.get(d, np.nan); M["tmin"][:, k] = tn.get(d, np.nan); M["chuva"][:, k] = ch[d]

    g["data_ini"] = str(hoje.date()); g["rodada_gfs"] = f"{rodada[:4]}-{rodada[4:6]}-{rodada[6:]}"
    for k in M:
        g[f"gfs_{k}"] = texto(M[k])
    gravar(T_GRADE, g)
    log(f"{T_GRADE}: {n} pontos gravados (previsão de {hoje.date()}, rodada GFS {g['rodada_gfs'].iloc[0]})")


# ------------------------------------------------------------------ 2. histórico CPTEC (últimos dias)
_ARVORES = {}


def no_municipio(lat2d, lon2d, v, mlat, mlon):
    """valor da célula válida mais próxima de cada município (igual ao robô do GitHub)."""
    ok = np.isfinite(v)
    chave = (v.shape, int(ok.sum()))
    if chave not in _ARVORES:
        _ARVORES[chave] = (cKDTree(np.c_[lat2d[ok], lon2d[ok]]), np.flatnonzero(ok))
    arv, pos = _ARVORES[chave]
    return v.ravel()[pos[arv.query(np.c_[mlat, mlon])[1]]]


def um_dia(d, mlat, mlon):
    out = {}
    b = baixar(f"{CPTEC}/MERGE/GPM/DAILY/{d:%Y/%m}/MERGE_CPTEC_{d:%Y%m%d}.grib2")
    if b:
        h = eccodes.codes_new_from_message(b)
        ni, nj = eccodes.codes_get(h, "Nj"), eccodes.codes_get(h, "Ni")
        v = eccodes.codes_get_values(h).reshape(ni, nj).astype(float)
        la = eccodes.codes_get_array(h, "latitudes").reshape(ni, nj); lo = eccodes.codes_get_array(h, "longitudes").reshape(ni, nj)
        miss = eccodes.codes_get(h, "missingValue"); eccodes.codes_release(h)
        v[(v == miss) | (v < 0) | (v > 1000)] = np.nan
        out["chuva"] = no_municipio(la, np.where(lo > 180, lo - 360, lo), v, mlat, mlon)
    for var in ("TMAX", "TMIN"):
        b = baixar(f"{CPTEC}/SAMeT/DAILY/{var}/{d:%Y/%m}/SAMeT_CPTEC_{var}_{d:%Y%m%d}.nc")
        if not b:
            continue
        with tempfile.NamedTemporaryFile(suffix=".nc") as f:
            f.write(b); f.flush()
            with h5py.File(f.name, "r") as hf:
                v = hf[var.lower()][0].astype(float); la = hf["lat"][:].astype(float); lo = hf["lon"][:].astype(float)
        v[(v < -100) | (v > 70)] = np.nan
        lo2, la2 = np.meshgrid(np.where(lo > 180, lo - 360, lo), la)
        out[var.lower()] = no_municipio(la2, lo2, v, mlat, mlon)
    return d, out


UF_SIGLA = {11: "RO", 12: "AC", 13: "AM", 14: "RR", 15: "PA", 16: "AP", 17: "TO", 21: "MA", 22: "PI", 23: "CE", 24: "RN",
            25: "PB", 26: "PE", 27: "AL", 28: "SE", 29: "BA", 31: "MG", 32: "ES", 33: "RJ", 35: "SP", 41: "PR", 42: "SC",
            43: "RS", 50: "MS", 51: "MT", 52: "GO", 53: "DF"}


def existe(tabela):
    try:
        ler(f"SELECT 1 FROM {tabela} LIMIT 1"); return True
    except Exception:
        return False


def municipios():
    """ibge_municipios do Gaio; se não existir neste projeto, cria a partir da lista pública do IBGE (kelvins)."""
    if existe(T_MUN):
        return ler(f"SELECT codigo_ibge, uf, latitude, longitude FROM {T_MUN}")
    log(f"{T_MUN} não existe neste projeto do Gaio: criando a partir da lista pública de municípios")
    m = pd.read_csv(io.BytesIO(baixar("https://raw.githubusercontent.com/kelvins/municipios-brasileiros/main/csv/municipios.csv")))
    m["uf"] = m["codigo_uf"].map(UF_SIGLA)
    m = m[["codigo_ibge", "nome", "uf", "latitude", "longitude"]].sort_values(["uf", "nome"])
    gravar(T_MUN, m)
    log(f"{T_MUN}: {len(m)} municípios gravados")
    return m


def montar_ano(ano, dias_baixar, mun, partir_do_gaio):
    """Baixa os dias pedidos do CPTEC e grava o ano inteiro na clima_c4_hist_anual (municípios, estados e Brasil)."""
    cods = mun["codigo_ibge"].astype(str).str.replace(r"\.0$", "", regex=True).tolist()
    ufs = mun["uf"].astype(str).to_numpy()
    mlat, mlon = mun["latitude"].to_numpy(), mun["longitude"].to_numpy()
    ini = dt.date(ano, 1, 1); ndias = (dt.date(ano, 12, 31) - ini).days + 1
    A = {v: np.full((len(cods), ndias), np.nan) for v in ("chuva", "tmax", "tmin")}
    if partir_do_gaio:                                   # ano já no Gaio: só os dias recentes mudam
        atual = ler(f"SELECT chave, chuva, tmax, tmin FROM {T_PACK} WHERE ano = '{ano}'").set_index("chave")
        for i, c in enumerate(cods):
            if c in atual.index:
                for v in A:
                    A[v][i] = numeros(atual.at[c, v], ndias)
    res = [r for r in paralelo(lambda d: um_dia(d, mlat, mlon), dias_baixar, 12) if r[1]]
    if partir_do_gaio and not res:                       # nada novo no CPTEC: não regrava o ano
        return False
    for d, out in res:
        for v, val in out.items():
            A[v][:, (d - ini).days] = np.round(val, 1)
    tem = np.where(np.isfinite(A["chuva"]).any(0) | np.isfinite(A["tmax"]).any(0) | np.isfinite(A["tmin"]).any(0))[0]
    if not len(tem):
        log(f"[AVISO] {ano}: CPTEC sem dados"); return False
    nd = int(tem.max()) + 1
    linhas = [pd.DataFrame({"chave": cods, "uf": ufs, **{v: texto(A[v][:, :nd]) for v in A}})]
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")                  # média de dia sem nenhum dado = vazio
        for u in sorted(set(ufs)):
            s_ = ufs == u
            linhas.append(pd.DataFrame({"chave": ["UF:" + u], "uf": [u], **{v: texto(np.nanmean(A[v][s_, :nd], 0, keepdims=True)) for v in A}}))
        linhas.append(pd.DataFrame({"chave": ["BR"], "uf": ["BR"], **{v: texto(np.nanmean(A[v][:, :nd], 0, keepdims=True)) for v in A}}))
    pacote = pd.concat(linhas, ignore_index=True)
    pacote.insert(2, "ano", str(ano)); pacote.insert(3, "dias", str(nd))
    pacote = pacote[["chave", "uf", "ano", "dias", "chuva", "tmax", "tmin"]]
    gravar(T_PACK, pacote, apagar_sql=f"ALTER TABLE {T_PACK} DELETE WHERE ano = '{ano}' SETTINGS mutations_sync = 2")
    log(f"{T_PACK} {ano}: {len(pacote)} linhas, {len(res)} dias baixados, até {ini + dt.timedelta(days=nd - 1)}")
    return True


def historico_cptec():
    mun = municipios()
    mun["latitude"] = pd.to_numeric(mun["latitude"]); mun["longitude"] = pd.to_numeric(mun["longitude"])
    mun = mun.dropna(subset=["latitude", "longitude"]).reset_index(drop=True)
    esperado = len(mun) + mun["uf"].nunique() + 1
    hoje = (dt.datetime.utcnow() + dt.timedelta(hours=FUSO_H)).date()
    presentes = {}
    if existe(T_PACK):
        c = ler(f"SELECT ano, count() AS n FROM {T_PACK} GROUP BY ano")
        presentes = {str(a): int(n) for a, n in zip(c["ano"], pd.to_numeric(c["n"]))}
    completos = {a for a, n in presentes.items() if n >= esperado}

    # carga dos anos que faltam (desde 2010), em partes: cada execução usa até MAX_MINUTOS
    faltam = [a for a in range(ANO_INICIAL, hoje.year) if str(a) not in completos]
    for ano in faltam:
        if time.time() - INICIO > MAX_MINUTOS * 60:
            log(f"[AVISO] ainda faltam {len(faltam) - faltam.index(ano)} anos do histórico: rode de novo para continuar")
            break
        dias = [dt.date(ano, 1, 1) + dt.timedelta(days=k) for k in range((dt.date(ano, 12, 31) - dt.date(ano, 1, 1)).days + 1)]
        montar_ano(ano, dias, mun, False)

    # ano atual: refaz os últimos dias (o CPTEC revisa os recentes); se o ano ainda não existe, monta inteiro
    recentes = [hoje - dt.timedelta(days=k) for k in range(DIAS_HIST, 0, -1)]
    for ano in sorted({d.year for d in recentes}):
        if str(ano) in completos or (ano == hoje.year and str(ano) in presentes):
            montar_ano(ano, [d for d in recentes if d.year == ano], mun, True)
        elif ano == hoje.year:
            montar_ano(ano, [dt.date(ano, 1, 1) + dt.timedelta(days=k) for k in range((hoje - dt.date(ano, 1, 1)).days)], mun, False)

    # lacunas: dias sem dado dentro dos anos já gravados (ex.: o CPTEC não tinha publicado). Baixa só esses dias.
    if time.time() - INICIO < MAX_MINUTOS * 60:
        completar_lacunas(mun, hoje, recentes)


def completar_lacunas(mun, hoje, recentes):
    br = ler(f"SELECT ano, chuva, tmax, tmin FROM {T_PACK} WHERE chave = 'BR'")
    ja = set(recentes)
    faltando = {}
    for _, r in br.iterrows():
        ano = int(r["ano"]); ini = dt.date(ano, 1, 1)
        fim = min(dt.date(ano, 12, 31), hoje - dt.timedelta(days=1))
        n = (fim - ini).days + 1
        if n <= 0:
            continue
        vazio = np.zeros(n, bool)
        for v in ("chuva", "tmax", "tmin"):
            vazio |= np.isnan(numeros(r[v], n))
        dias = [ini + dt.timedelta(days=int(k)) for k in np.flatnonzero(vazio)]
        dias = [d for d in dias if d not in ja]
        if dias:
            faltando[ano] = dias
    total = sum(len(d) for d in faltando.values())
    if not total:
        log("histórico completo: nenhum dia faltando"); return
    log(f"histórico: {total} dias com dado faltando; completando até {MAX_LACUNAS} nesta execução")
    resta = MAX_LACUNAS
    for ano in sorted(faltando):
        if resta <= 0 or time.time() - INICIO > MAX_MINUTOS * 60:
            break
        dias = faltando[ano][:resta]; resta -= len(dias)
        if not montar_ano(ano, dias, mun, True):
            log(f"{ano}: {len(dias)} dias ainda indisponíveis no CPTEC ({dias[0]} ... {dias[-1]})")


def _executar():
    erros = []
    for nome, f in (("previsão GFS", previsao_gfs), ("histórico CPTEC", historico_cptec)):
        try:
            f()
        except Exception:
            erros.append(nome); log(f"[ERRO] {nome}:", traceback.format_exc()[-1500:])
    log("pronto" if not erros else "terminou com erro em: " + ", ".join(erros))
    if erros:
        raise RuntimeError("falhou: " + ", ".join(erros))


# O Gaio já coloca este código dentro da função gaio_main dele: basta executar.
_executar()
