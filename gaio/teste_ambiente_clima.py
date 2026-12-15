"""teste_ambiente_clima  -  Gaio DataOS
Teste rápido (1 a 3 minutos) para saber se o Python do Gaio consegue fazer sozinho o que hoje o GitHub faz
para o Painel de Clima (histórico CPTEC + previsão NOAA GFS). Não cria nem altera nenhuma tabela.

Cole numa tarefa Python do Gaio, rode uma vez e me mande o texto que aparecer no log
(as linhas que começam com OK / FALHOU / INFO).
"""
import sys, os, time, subprocess, tempfile, datetime as dt, traceback

RES = []


def info(t):
    print("INFO  ", t, flush=True)


def ok(nome, t0, extra=""):
    RES.append((nome, True)); print(f"OK     {nome} ({time.time() - t0:.1f} s) {extra}", flush=True)


def falhou(nome, e):
    RES.append((nome, False)); print(f"FALHOU {nome}: {str(e)[:300]}", flush=True)


def _executar():
    t_ini = time.time()
    info(f"Python {sys.version.split()[0]} | {os.cpu_count()} CPU | pasta temporária {tempfile.gettempdir()}")
    try:
        import shutil
        info(f"espaço livre no temporário: {shutil.disk_usage(tempfile.gettempdir()).free / 1e9:.1f} GB")
    except Exception:
        pass

    # 1) bibliotecas: requests, numpy (já devem existir) e eccodes / h5py / scipy (leitura dos arquivos de clima)
    t0 = time.time()
    falta = []
    for mod in ("requests", "numpy", "eccodes", "h5py", "scipy"):
        try:
            __import__(mod)
        except Exception:
            falta.append(mod)
    if falta:
        info("instalando: " + ", ".join(falta))
        pacotes = [("eccodes eccodeslib" if m == "eccodes" else m) for m in falta]
        r = subprocess.run([sys.executable, "-m", "pip", "install", "-q", *" ".join(pacotes).split()],
                           capture_output=True, text=True)
        if r.returncode != 0:
            info("pip: " + (r.stderr or r.stdout)[-400:])
    try:
        import requests, numpy as np, eccodes, h5py, scipy  # noqa: F401
        ok("bibliotecas (requests, numpy, eccodes, h5py, scipy)", t0)
    except Exception as e:
        falhou("bibliotecas", e)
        return
    import requests, numpy as np, eccodes, h5py

    ontem = dt.datetime.utcnow().date() - dt.timedelta(days=1)

    # 2) NOAA GFS na AWS: baixa só o campo de chuva de um horário (como o robô faz) e lê com o eccodes
    t0 = time.time()
    try:
        base = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{ontem:%Y%m%d}/00/atmos/gfs.t00z.pgrb2.0p25.f024"
        linhas = requests.get(base + ".idx", timeout=60).text.splitlines()
        i = next(k for k, l in enumerate(linhas) if ":PRATE:surface:" in l)
        ini, fim = int(linhas[i].split(":")[1]), int(linhas[i + 1].split(":")[1]) - 1
        r = requests.get(base, headers={"Range": f"bytes={ini}-{fim}"}, timeout=120); r.raise_for_status()
        h = eccodes.codes_new_from_message(r.content)
        v = eccodes.codes_get_values(h); eccodes.codes_release(h)
        ok("NOAA GFS (AWS)", t0, f"{len(r.content) / 1e6:.1f} MB, {v.size} pontos")
    except Exception as e:
        falhou("NOAA GFS (AWS)", e)

    # 3) CPTEC MERGE (chuva observada, GRIB2)
    t0 = time.time()
    try:
        u = f"https://ftp.cptec.inpe.br/modelos/tempo/MERGE/GPM/DAILY/{ontem:%Y/%m}/MERGE_CPTEC_{ontem:%Y%m%d}.grib2"
        r = requests.get(u, timeout=120)
        if r.status_code == 404:                       # o MERGE de ontem pode ainda não ter saído
            d2 = ontem - dt.timedelta(days=2)
            u = f"https://ftp.cptec.inpe.br/modelos/tempo/MERGE/GPM/DAILY/{d2:%Y/%m}/MERGE_CPTEC_{d2:%Y%m%d}.grib2"
            r = requests.get(u, timeout=120)
        r.raise_for_status()
        h = eccodes.codes_new_from_message(r.content); n = eccodes.codes_get_size(h, "values"); eccodes.codes_release(h)
        ok("CPTEC MERGE (chuva)", t0, f"{len(r.content) / 1e6:.1f} MB, {n} pontos")
    except Exception as e:
        falhou("CPTEC MERGE (chuva)", e)

    # 4) CPTEC SAMeT (temperatura observada, NetCDF)
    t0 = time.time()
    try:
        d = ontem - dt.timedelta(days=2)
        u = f"https://ftp.cptec.inpe.br/modelos/tempo/SAMeT/DAILY/TMAX/{d:%Y/%m}/SAMeT_CPTEC_TMAX_{d:%Y%m%d}.nc"
        r = requests.get(u, timeout=120); r.raise_for_status()
        with tempfile.NamedTemporaryFile(suffix=".nc", delete=False) as f:
            f.write(r.content); nome = f.name
        with h5py.File(nome, "r") as hf:
            forma = hf["tmax"].shape
        os.remove(nome)
        ok("CPTEC SAMeT (temperatura)", t0, f"{len(r.content) / 1e6:.1f} MB, grade {forma}")
    except Exception as e:
        falhou("CPTEC SAMeT (temperatura)", e)

    # 5) velocidade: 8 campos do GFS em paralelo (o robô baixa ~190 por dia)
    t0 = time.time()
    try:
        from concurrent.futures import ThreadPoolExecutor

        def campo(h):
            b = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{ontem:%Y%m%d}/00/atmos/gfs.t00z.pgrb2.0p25.f{h:03d}"
            ls = requests.get(b + ".idx", timeout=60).text.splitlines()
            k = next(j for j, l in enumerate(ls) if ":TMAX:2 m above ground:" in l)
            a, z = int(ls[k].split(":")[1]), int(ls[k + 1].split(":")[1]) - 1
            return len(requests.get(b, headers={"Range": f"bytes={a}-{z}"}, timeout=120).content)
        with ThreadPoolExecutor(8) as ex:
            tam = sum(ex.map(campo, range(6, 54, 6)))
        seg = time.time() - t0
        ok("velocidade GFS (8 campos em paralelo)", t0, f"{tam / 1e6:.1f} MB -> previsão diária completa estimada em ~{seg * 190 / 8 / 60:.0f} min")
    except Exception as e:
        falhou("velocidade GFS", e)

    print("-" * 60, flush=True)
    print("RESUMO:", " | ".join(f"{n}: {'OK' if s else 'FALHOU'}" for n, s in RES), flush=True)
    print(f"tempo total {time.time() - t_ini:.0f} s", flush=True)


# O Gaio já coloca este código dentro da função gaio_main dele: basta executar.
try:
    _executar()
except Exception:
    print("[ERRO]", traceback.format_exc(), flush=True)
