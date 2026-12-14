"""Funcoes comuns: municipios, leitura de GRIB, interpolacao nos pontos e agregacao diaria."""
import os, io, re, tempfile, datetime as dt
from concurrent.futures import ThreadPoolExecutor
import numpy as np, pandas as pd, requests
import eccodes

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAIDA = os.path.join(RAIZ, "saida")
os.makedirs(SAIDA, exist_ok=True)
FUSO_H = -3                       # dia local = horario de Brasilia (00h-24h)
CAIXA = dict(lat_min=-35.0, lat_max=6.0, lon_min=-75.0, lon_max=-31.0)   # Brasil com folga

SESSAO = requests.Session()
SESSAO.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=32, max_retries=3))


def municipios():
    return pd.read_csv(os.path.join(RAIZ, "dados", "municipios.csv"))


def grade():
    """Pontos da grade 0,25 grau do Brasil (previsao por ponto/fazenda): celula, lat, lon, alt_modelo."""
    g = pd.read_csv(os.path.join(RAIZ, "dados", "grade.csv"))
    return g.rename(columns={"lat": "latitude", "lon": "longitude"})


def para_texto(m):
    """Matriz [pontos, dias] -> lista de textos '12.3,,4.5' (vazio = sem dado)."""
    out = []
    for lin in np.asarray(m, np.float64):
        out.append(",".join("" if not np.isfinite(v) else f"{v:.1f}".rstrip("0").rstrip(".") for v in lin))
    return out


def baixar(url, inicio=None, fim=None, tentativas=3, timeout=120):
    h = {"Range": f"bytes={inicio}-{'' if fim is None else fim}"} if inicio is not None else {}
    for t in range(tentativas):
        try:
            r = SESSAO.get(url, headers=h, timeout=timeout)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content
        except Exception:
            if t == tentativas - 1:
                raise
    return None


def paralelo(func, itens, n=16):
    with ThreadPoolExecutor(n) as ex:
        return list(ex.map(func, itens))


# ---------------------------------------------------------------- GRIB
def iter_grib(caminho):
    """Le um arquivo GRIB mensagem a mensagem (dicts: nome, ini_h, fim_h, lats, lons, valores 2D...)."""
    with open(caminho, "rb") as fh:
        while True:
            g = eccodes.codes_grib_new_from_file(fh)
            if g is None:
                break
            try:
                yield _ler_msg(g)
            finally:
                eccodes.codes_release(g)


def mensagens_grib(dados_bytes):
    with tempfile.NamedTemporaryFile(suffix=".grb") as f:
        f.write(dados_bytes); f.flush()
        return list(iter_grib(f.name))


def _ler_msg(g):
    get = lambda k: eccodes.codes_get(g, k)
    ni, nj = get("Ni"), get("Nj")
    tipo = get("gridType")
    if tipo in ("regular_ll", "regular_gg"):
        lats = np.array(eccodes.codes_get_array(g, "distinctLatitudes"), float)
        lons = np.array(eccodes.codes_get_array(g, "distinctLongitudes"), float)
    else:
        raise ValueError(f"grade nao suportada: {tipo}")
    v = eccodes.codes_get_values(g).reshape(nj, ni).astype(np.float32)
    miss = get("missingValue")
    v[v == miss] = np.nan
    # ordem das latitudes no arquivo
    if get("jScansPositively") == 0 and lats[0] < lats[-1]:
        lats = lats[::-1]
    try:
        ini, fim = int(get("startStep")), int(get("endStep"))
    except Exception:
        ini = fim = 0
    if get("stepUnits") == 0:              # minutos (raro)
        ini, fim = ini // 60, fim // 60
    try:
        numero = int(get("number"))
    except Exception:
        numero = 0
    try:
        unidade = get("units")
    except Exception:
        unidade = ""
    return dict(nome=get("shortName"), unidade=unidade, ini_h=ini, fim_h=fim, lats=lats, lons=lons, valores=v,
                data=str(get("dataDate")), hora=int(get("dataTime")) // 100, membro=numero)


class Interpolador:
    """Pesos bilineares (modelos) ou vizinho valido mais proximo (observado), calculados uma vez por grade."""
    def __init__(self, lats, lons, plat, plon, modo="bilinear", mascara=None):
        lons = np.where(lons > 180, lons - 360, lons)
        self.ordem_lon = np.argsort(lons)
        lons = lons[self.ordem_lon]
        self.inv_lat = lats[0] > lats[-1]
        if self.inv_lat:
            lats = lats[::-1]
        self.modo = modo
        if modo == "bilinear":
            i = np.clip(np.searchsorted(lats, plat) - 1, 0, len(lats) - 2)
            j = np.clip(np.searchsorted(lons, plon) - 1, 0, len(lons) - 2)
            wy = np.clip((plat - lats[i]) / (lats[i + 1] - lats[i]), 0, 1)
            wx = np.clip((plon - lons[j]) / (lons[j + 1] - lons[j]), 0, 1)
            self.idx = (i, j, wy, wx)
        else:
            from scipy.spatial import cKDTree
            yy, xx = np.meshgrid(lats, lons, indexing="ij")
            ok = np.ones(yy.shape, bool) if mascara is None else self._arruma(mascara)
            arv = cKDTree(np.c_[yy[ok], xx[ok]])
            _, k = arv.query(np.c_[plat, plon])
            iy, ix = np.nonzero(ok)
            self.idx = (iy[k], ix[k])

    def _arruma(self, v):
        v = v[:, self.ordem_lon]
        return v[::-1] if self.inv_lat else v

    def __call__(self, v):
        v = self._arruma(v)
        if self.modo == "bilinear":
            i, j, wy, wx = self.idx
            return ((1 - wy) * (1 - wx) * v[i, j] + (1 - wy) * wx * v[i, j + 1]
                    + wy * (1 - wx) * v[i + 1, j] + wy * wx * v[i + 1, j + 1])
        return v[self.idx]


_CACHE = {}
def nos_pontos(msg, mun, modo="bilinear"):
    chave = (len(msg["lats"]), len(msg["lons"]), float(msg["lats"][0]), float(msg["lons"][0]), modo,
             len(mun), float(mun.latitude.values[0]))
    if chave not in _CACHE:
        mascara = np.isfinite(msg["valores"]) if modo != "bilinear" else None
        _CACHE[chave] = Interpolador(msg["lats"], msg["lons"], mun.latitude.values, mun.longitude.values, modo, mascara)
    return _CACHE[chave](msg["valores"])


# ---------------------------------------------------------------- agregacao diaria
def diario(registros, rodada, n_pontos, min_horas_chuva=23, dividir=True):
    """registros: lista de (var, ini_h, fim_h, valores[n_pontos]) com horas contadas a partir da rodada (UTC).
    var: 't' (instantaneo), 'tmax'/'tmin' (extremo do intervalo, K ou C), 'chuva' (mm no intervalo).
    Retorna DataFrame (ponto, data, tmax, tmin, chuva) em dia local."""
    base = pd.Timestamp(rodada) + pd.Timedelta(hours=FUSO_H)
    tx, tn, ch, horas = {}, {}, {}, {}

    def dia(h):
        return (base + pd.Timedelta(hours=h)).normalize()

    for var, ini, fim, val in registros:
        val = np.asarray(val, np.float64)
        if var in ("t", "tmax", "tmin"):
            if np.nanmean(val) > 150:
                val = val - 273.15
            d = dia(fim if var == "t" else (ini + fim) / 2)
            if var in ("t", "tmax"):
                tx[d] = np.fmax(tx.get(d, np.full(n_pontos, np.nan)), val)
            if var in ("t", "tmin"):
                tn[d] = np.fmin(tn.get(d, np.full(n_pontos, np.nan)), val)
        else:
            val = np.clip(val, 0, None)
            if not dividir:                                 # intervalo inteiro no dia do meio (nao espalha a chuva)
                d = dia((ini + fim) / 2)
                ch[d] = ch.get(d, 0) + val
                horas[d] = horas.get(d, 0) + (fim - ini)
                continue
            a, b = base + pd.Timedelta(hours=ini), base + pd.Timedelta(hours=fim)
            while a < b:                                    # divide o intervalo nas meias-noites
                fim_dia = a.normalize() + pd.Timedelta(days=1)
                c = min(b, fim_dia)
                frac = (c - a) / (base + pd.Timedelta(hours=fim) - (base + pd.Timedelta(hours=ini)))
                d = a.normalize()
                ch[d] = ch.get(d, 0) + val * frac
                horas[d] = horas.get(d, 0) + (c - a).total_seconds() / 3600
                a = c
    dias = sorted(set(tx) | set(tn) | set(ch))
    partes = []
    for d in dias:
        chuva = ch.get(d) if horas.get(d, 0) >= min_horas_chuva else None
        if chuva is None and d not in tx:
            continue
        if ch and chuva is None:            # dia incompleto (inicio/fim da rodada): descarta
            continue
        partes.append(pd.DataFrame({
            "ponto": np.arange(n_pontos), "data": d.date(),
            "tmax": tx.get(d, np.full(n_pontos, np.nan)), "tmin": tn.get(d, np.full(n_pontos, np.nan)),
            "chuva": chuva if chuva is not None else np.full(n_pontos, np.nan)}))
    return pd.concat(partes, ignore_index=True) if partes else pd.DataFrame()


def finalizar(df, mun, modelo=None, rodada=None, hoje=None):
    df = df.copy()
    df["cod_ibge"] = mun.codigo_ibge.values[df.pop("ponto").values].astype("int32")
    df["data"] = pd.to_datetime(df["data"]).dt.date
    for c in ("tmax", "tmin", "chuva"):
        df[c] = df[c].astype("float64").round(1).astype("float32")
    if modelo:
        df["modelo"] = modelo
        df["rodada"] = pd.Timestamp(rodada).date()
        df["lead_dias"] = (pd.to_datetime(df["data"]) - pd.Timestamp(hoje)).dt.days.astype("int16")
        return df[["cod_ibge", "data", "modelo", "rodada", "lead_dias", "tmax", "tmin", "chuva"]]
    return df[["cod_ibge", "data", "tmax", "tmin", "chuva"]]


def log(*a):
    print(dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S"), *a, flush=True)
