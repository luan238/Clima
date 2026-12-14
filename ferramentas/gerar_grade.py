"""Gera os arquivos fixos da previsao por ponto (roda uma vez; o resultado fica no repositorio).

  dados/grade.csv          pontos da grade 0,25 grau do Brasil (com 1 celula de folga na fronteira e no litoral):
                           celula ("ilat_ilon" = graus x 4), lat, lon, alt_modelo (altitude do relevo do GFS, m)
  dados/altitude.parquet   relevo Copernicus DEM 90 m, media a cada 1/60 grau (~1,8 km), 1 linha por faixa de latitude:
                           linha (0 = 6N), valores (altitudes separadas por virgula; coluna 0 = 75W)

Uso: cd ferramentas && python gerar_grade.py   (precisa de rasterio e shapely)
"""
import os, sys, io, datetime as dt
import numpy as np, pandas as pd, requests
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from comum import baixar, mensagens_grib, paralelo

RAIZ = os.path.join(os.path.dirname(__file__), "..")
PASSO = 0.25
ALT_N, ALT_O, ALT_PX = 6.0, -75.0, 60          # grade de altitude: origem 6N 75W, 60 pontos por grau
ALT_LIN, ALT_COL = 40 * ALT_PX, 43 * ALT_PX     # ate 34S e 32W


def brasil():
    from shapely.geometry import shape
    from shapely.ops import unary_union
    r = requests.get("https://servicodados.ibge.gov.br/api/v3/malhas/paises/BR?formato=application/vnd.geo+json&qualidade=intermediaria", timeout=120)
    r.raise_for_status()
    return unary_union([shape(f["geometry"]) for f in r.json()["features"]])


def gfs_fixos():
    """Mascara de terra e relevo do GFS 0,25 (rodada de ontem, f000)."""
    d = (dt.datetime.utcnow() - dt.timedelta(days=1)).strftime("%Y%m%d")
    url = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{d}/00/atmos/gfs.t00z.pgrb2.0p25.f000"
    linhas = baixar(url + ".idx").decode().splitlines()
    out = {}
    for i, l in enumerate(linhas):
        p = l.split(":")
        if p[3] == "HGT" and p[4] == "surface":
            ini, fim = int(p[1]), int(linhas[i + 1].split(":")[1]) - 1
            m = mensagens_grib(baixar(url, ini, fim))[0]
            out["hgt"] = m
    return out["hgt"]


def main():
    from shapely import contains_xy
    br = brasil()
    lats = np.round(np.arange(-34.0, 5.5 + 1e-9, PASSO), 2)
    lons = np.round(np.arange(-74.5, -32.0 + 1e-9, PASSO), 2)
    yy, xx = np.meshgrid(lats, lons, indexing="ij")
    dentro = contains_xy(br, xx, yy)
    # folga de 1 celula: a interpolacao de um ponto na fronteira/litoral usa as 4 celulas em volta
    folga = dentro.copy()
    for dy in (-1, 0, 1):
        for dx in (-1, 0, 1):
            folga |= np.roll(np.roll(dentro, dy, 0), dx, 1)
    # celulas com algum canto dentro do pais (pais menor que a celula, ilhas)
    for dy in (-.5, .5):
        for dx in (-.5, .5):
            folga |= contains_xy(br, xx + dx * PASSO, yy + dy * PASSO)
    m = gfs_fixos()
    glat, glon = np.asarray(m["lats"]), np.asarray(m["lons"])
    glon = np.where(glon > 180, glon - 360, glon)
    il = {round(v * 4): i for i, v in enumerate(glat)}
    jl = {round(v * 4): j for j, v in enumerate(glon)}
    hgt = np.asarray(m["valores"])
    sel = np.argwhere(folga)
    grade = pd.DataFrame({"lat": yy[folga], "lon": xx[folga]})
    grade["celula"] = [f"{round(a * 4)}_{round(b * 4)}" for a, b in zip(grade.lat, grade.lon)]
    grade["alt_modelo"] = [int(round(max(0.0, float(hgt[il[round(a * 4)], jl[round(b * 4)]])))) for a, b in zip(grade.lat, grade.lon)]
    grade = grade[["celula", "lat", "lon", "alt_modelo"]]
    grade.to_csv(os.path.join(RAIZ, "dados", "grade.csv"), index=False)
    print("grade:", len(grade), "celulas", flush=True)

    # ---------------- altitude Copernicus DEM 90 m (media por bloco de 1/60 grau)
    import rasterio
    from rasterio.enums import Resampling
    os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
    existentes = set(requests.get("https://copernicus-dem-90m.s3.amazonaws.com/tileList.txt", timeout=60).text.split())
    blocos = sorted({(int(np.floor(a)), int(np.floor(b))) for a, b in zip(grade.lat, grade.lon)} |
                    {(int(np.floor(a - .2)), int(np.floor(b - .2))) for a, b in zip(grade.lat, grade.lon)})
    alt = np.full((ALT_LIN, ALT_COL), np.nan, np.float32)

    def nome(s, o):
        return f"Copernicus_DSM_COG_30_{'S' if s < 0 else 'N'}{abs(s):02d}_00_{'W' if o < 0 else 'E'}{abs(o):03d}_00_DEM"

    def ler(b):
        s, o = b
        n = nome(s, o)
        if n not in existentes:
            return b, None
        for t in range(3):
            try:
                with rasterio.open(f"/vsicurl/https://copernicus-dem-90m.s3.amazonaws.com/{n}/{n}.tif") as f:
                    return b, f.read(1, out_shape=(ALT_PX, ALT_PX), resampling=Resampling.average)
            except Exception as e:
                erro = e
        print("falhou", n, erro, flush=True)
        return b, None

    for (s, o), a in paralelo(ler, blocos, 24):
        if a is None:
            continue
        r0 = int(round((ALT_N - (s + 1)) * ALT_PX)); c0 = int(round((o - ALT_O) * ALT_PX))
        if 0 <= r0 and r0 + ALT_PX <= ALT_LIN and 0 <= c0 and c0 + ALT_PX <= ALT_COL:
            alt[r0:r0 + ALT_PX, c0:c0 + ALT_PX] = a
    print("altitude: blocos lidos", int(np.isfinite(alt).sum() / ALT_PX ** 2), flush=True)
    linhas = [",".join("" if not np.isfinite(v) else str(int(round(v))) for v in alt[r]) for r in range(ALT_LIN)]
    pd.DataFrame({"linha": np.arange(ALT_LIN), "valores": linhas}).to_parquet(
        os.path.join(RAIZ, "dados", "altitude.parquet"), index=False, compression="zstd")
    print("pronto", flush=True)


if __name__ == "__main__":
    main()
