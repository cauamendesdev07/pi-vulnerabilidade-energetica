# Colab — perfil dos CSVs do GeoSampa (somente leitura): o que dá para usar?
import io
import re
import zipfile
from pathlib import Path

import polars as pl

from pi6.config import RAIZ  # caminhos: ver pi6/config.py
from pi6.relatorio import relatorio

pl.Config.set_tbl_cols(-1)
pl.Config.set_tbl_width_chars(250)
pl.Config.set_fmt_str_lengths(120)

PASTA = RAIZ / "Infraestrutura e Cidade" / "GeoSampa"   # procura também nas subpastas
SAIDA = Path("/content/drive/MyDrive/perfil_geosampa_PI6.txt")


# ----------------------------------------------------------------------------- leitura
def ler_csv(dados: bytes):
    """Detecta encoding e separador e lê tudo como texto."""
    try:
        cabeca = dados[:20000].decode("utf-8")
        encoding = "utf8-lossy"
    except UnicodeDecodeError:
        cabeca = dados[:20000].decode("latin-1")
        encoding = "latin1"
    primeira = cabeca.splitlines()[0] if cabeca else ""
    sep = max([";", ",", "\t", "|"], key=primeira.count)
    df = pl.read_csv(io.BytesIO(dados), separator=sep, encoding=encoding,
                     infer_schema=False, truncate_ragged_lines=True)
    return df, encoding, sep


def arquivos_csv(pasta):
    """Devolve (nome, bytes) de cada CSV, inclusive CSVs dentro de ZIPs."""
    for f in sorted(pasta.rglob("*")):
        if not f.is_file():
            continue
        if f.suffix.lower() == ".csv":
            yield f.relative_to(RAIZ).as_posix(), f.read_bytes()
        elif f.suffix.lower() == ".zip":
            with zipfile.ZipFile(f) as z:
                for n in z.namelist():
                    if n.lower().endswith(".csv"):
                        yield f"{f.relative_to(RAIZ).as_posix()} :: {n}", z.read(n)


# ----------------------------------------------------------------------------- análises
def como_numero(serie):
    return serie.str.strip_chars().str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)


def datas(df):
    """Colunas que parecem data: devolve {coluna: série de datas}."""
    achadas = {}
    for c in df.columns:
        if not re.search(r"(^dt|data|date)", c.lower()):
            continue
        base = df[c].str.strip_chars().str.slice(0, 10)
        conv = pl.select(pl.coalesce(
            base.str.strptime(pl.Date, "%Y-%m-%d", strict=False),
            base.str.strptime(pl.Date, "%d/%m/%Y", strict=False),
        )).to_series()
        if conv.drop_nulls().len() > 0:
            achadas[c] = conv
    return achadas


def coordenadas(df):
    """Procura coordenadas pelos VALORES (não pelo nome): testa se cada coluna numérica
    cai na faixa da cidade de SP em UTM 23S ou em graus. Usa os percentis 1% e 99%
    para não ser derrubado por alguns valores errados."""
    wkt = [c for c in df.columns if df[c].drop_nulls().head(50).str.contains(r"(?i)^\s*(multi)?point").any()]
    resultado = []
    for c in df.columns:
        if c in wkt:
            continue
        ok = como_numero(df[c]).drop_nulls()
        if ok.len() < max(1, 0.5 * df.height):      # precisa ser numérica em pelo menos metade das linhas
            continue
        p1, p99 = ok.quantile(0.01), ok.quantile(0.99)
        if 280_000 <= p1 and p99 <= 380_000:
            tipo = "UTM 23S - X (Leste)"
        elif 7_300_000 <= p1 and p99 <= 7_420_000:
            tipo = "UTM 23S - Y (Norte)"
        elif -24.2 <= p1 and p99 <= -23.2:
            tipo = "latitude (graus)"
        elif -47.0 <= p1 and p99 <= -46.2:
            tipo = "longitude (graus)"
        else:
            continue
        resultado.append((c, ok.len() / df.height, ok.min(), ok.max(), tipo))
    return resultado, wkt


def perfil(nome, dados):
    print("\n" + "=" * 100)
    print(nome, f"| {len(dados) / 1e6:.2f} MB")
    df, encoding, sep = ler_csv(dados)
    print(f"Linhas: {df.height} | colunas: {df.width} | encoding: {encoding} | separador: {sep!r}")
    print("Colunas:", df.columns)
    print(df.head(3))

    # Período
    ds = datas(df)
    periodo = ""
    for c, s in ds.items():
        print(f"\nData '{c}': {s.min()} a {s.max()} | não reconhecidas: {s.null_count()}")
        anos = s.dt.year().alias("ano")
        print(anos.value_counts().sort("ano"))
        periodo = periodo or f"{s.min()} a {s.max()}"

    # Coordenadas
    coords, wkt = coordenadas(df)
    print("\nCoordenadas:")
    if not coords and not wkt:
        print("  NENHUMA coluna de coordenada encontrada")
    for c, cobertura, mn, mx, tipo in coords:
        print(f"  {c}: {cobertura:.1%} preenchida | min {mn} | max {mx} | parece: {tipo}")
    for c in wkt:
        print(f"  {c}: geometria em texto (WKT), ex.: {df[c].drop_nulls()[0][:60]}")

    # Categorias (tipo de ocorrência, subprefeitura, distrito...)
    print("\nColunas categóricas (até 60 valores distintos):")
    colunas_geo = {c for c, *_ in coords} | set(wkt)
    for c in df.columns:
        n = df[c].n_unique()
        if 1 < n <= 60 and c not in ds and c not in colunas_geo:
            topo = df[c].value_counts(sort=True).head(12)
            valores = ", ".join(f"{r[0]} ({r[1]})" for r in topo.iter_rows())
            print(f"  {c} [{n} valores]: {valores}")

    partes = [f"{c} ({t})" for c, _, _, _, t in coords] + [f"{c} (WKT)" for c in wkt]
    return {"arquivo": nome, "linhas": df.height, "periodo": periodo,
            "coordenadas": ", ".join(partes) if partes else "NENHUMA"}


def main():
    assert PASTA.exists(), f"Pasta não encontrada: {PASTA}"
    resumo = []
    for nome, dados in arquivos_csv(PASTA):
        try:
            resumo.append(perfil(nome, dados))
        except Exception as e:
            print(f"ERRO em {nome}: {type(e).__name__}: {e}")
    print("\n" + "=" * 100 + "\nRESUMO")
    if resumo:
        print(pl.DataFrame(resumo))
    else:
        print(f"Nenhum CSV encontrado em {PASTA}")


if __name__ == "__main__":
    with relatorio(SAIDA):
        main()
