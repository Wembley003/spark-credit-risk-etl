"""Prepara la cartera real de LendingClub para el ETL.

Lee el split train de LendingClub (Hugging Face ``zyplai/stabilization-uplift``,
``lending_club/train.parquet``: 50,000 préstamos reales, 2007-07 a 2018-03) y
escribe ``data/lendingclub_sample.csv`` con el esquema canónico del ETL
(``id_credito, segmento, ead, pd, lgd, estatus``).

Por qué esto existe y por qué así: un préstamo personal no trae su PD ni
su LGD escritas en ninguna columna — lo que trae es el desenlace
(``loan_status``) y lo que se pagó (``total_pymnt``) y se recuperó
(``recoveries``). La PD y la LGD no se inventan: se calibran con lo
que de verdad pasó, grado por grado, sobre el archivo completo de
50,000 préstamos. Es la misma idea que en física experimental:
primero se mide la tasa de fallos de cada clase de muestra y luego
se aplica esa tasa a cada ejemplar de la clase. El grado (A–G) es la
clase: LendingClub ya ordena los préstamos por riesgo con él, y
dentro de un grado los préstamos se comportan de forma parecida.

- Impago (default) = ``loan_status`` contiene "Charged Off" o es
  "Default". En el archivo completo son 9,703 de 50,000 (19.41%).
- PD del grado = impagos del grado / préstamos del grado.
- LGD del grado = pérdida realizada sobre lo financiado, medida en
  los impagados del grado: sum(max(funded_amnt - total_pymnt, 0)) /
  sum(funded_amnt). Es decir, de cada dólar financiado a un préstamo
  que acabó impagando, cuánto no se recuperó nunca: lo pagado
  (``total_pymnt``) ya incluye las recuperaciones post-castigo, y el
  suelo en cero por préstamo impide que un préstamo que pagó más de
  lo financiado (por los intereses) genere una "pérdida negativa".
  El denominador es lo financiado de los impagados del grado, no el
  ``out_prncp`` de la columna: en este archivo ``out_prncp`` vale
  cero para 9,701 de los 9,703 impagados (LendingClub lo pone a cero
  al castigar el préstamo), así que la columna no mide el principal
  vivo al impago y la fórmula literal con ella daría una LGD sin
  sentido (negativa). Esta es la misma definición de LGD que usa el
  proyecto hermano ``credit-risk-portfolio-analytics`` a nivel de
  segmento (PRIME 45.19%, NEAR_PRIME 46.63%, SUBPRIME 46.39%): la
  columna cuadra porque el denominador es el mismo.
- Variante secundaria (solo informativa): LGD = 1 - recoveries /
  funded_amnt sobre los impagados del grado (~92%). Es la que usó
  el tablero para su EL ~$135M: mide solo lo recuperado tras el
  castigo contra todo lo financiado, ignorando lo que el préstamo
  ya había pagado antes de impagar. Por eso da una LGD mucho mayor
  y un EL mucho mayor. No es la LGD primaria de este repo.
- EAD = ``funded_amnt`` (lo que se financió de verdad, en dólares).
- Estatus = "vencido" si el préstamo está en mora (Late 16-30,
  Late 31-120, In Grace Period) o castigado (Charged Off, Default);
  "vigente" si se pagó (Fully Paid, incluidas las dos variantes que
  no cumplen la política de crédito). La morosidad del ETL es, por
  tanto, la exposición en mora o castigada sobre la exposición total.

La muestra: 10,000 préstamos, muestreo aleatorio estratificado por
``loan_status`` con semilla 42, reparto proporcional por resto mayor
(largest remainder). Se estratifica por estatus y no por grado para
que la tasa de impago de la muestra reproduzca la del archivo
completo (19.41%): si el sorteo fuera simple, una muestra podría
salir con más o menos impagos por azar y la PD dejaría de ser la
medida. Los 2 préstamos con estatus "Default" no entran en la
muestra: su cuota proporcional es 0.4 préstamos y el resto mayor no
les alcanza; la definición de impago los sigue incluyendo en la
calibración sobre el archivo completo.

El ``id_credito`` es ``LC-`` más la posición (base 0, 6 dígitos) del
préstamo en el archivo original: estable mientras no cambie el
archivo, y el SHA-256 se verifica antes de hacer nada.

Uso:

    python3 scripts/prepare_lendingclub_sample.py
    python3 scripts/prepare_lendingclub_sample.py --source otro.parquet --n 10000 --seed 42

Necesita pandas y pyarrow. No toca el ETL: solo produce su entrada.
"""

from __future__ import annotations

import argparse
import hashlib
import math
import sys
from pathlib import Path

import pandas as pd

# La procedencia se verifica, no se da por sentada: si el archivo
# cambió, la calibración ya no es la documentada y el script se niega.
SOURCE_URL = (
    "https://huggingface.co/datasets/zyplai/stabilization-uplift/"
    "resolve/main/lending_club/train.parquet"
)
SOURCE_SHA256 = (
    "5780cb1819e822325946db81ad2280e6bbab92c1c0412e9ac4d5f234d4eb69ab"
)
SOURCE_ROWS = 50_000
DOWNLOADED = "2026-12-04"

DEFAULT_SOURCE = (
    Path.home()
    / "workspace"
    / "real-data"
    / "fannie-mae"
    / "lendingclub-zyplai-train.parquet"
)

LATE_STATUSES = (
    "Late (16-30 days)",
    "Late (31-120 days)",
    "In Grace Period",
)

DEFAULT_N = 10_000
DEFAULT_SEED = 42


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_default(loan_status: pd.Series) -> pd.Series:
    """Impago observado: castigado o en default (incluidas las dos
    variantes que no cumplen la política de crédito)."""
    return loan_status.str.contains("Charged Off") | (loan_status == "Default")


def _is_late(loan_status: pd.Series) -> pd.Series:
    return loan_status.isin(LATE_STATUSES)


def calibrate(df: pd.DataFrame) -> pd.DataFrame:
    """PD y LGD por grado, medidas sobre el archivo completo.

    Devuelve un DataFrame con una fila por grado: n, impagos, PD, LGD
    (pérdida realizada) y LGD secundaria (solo recuperies/funded).
    La LGD primaria es la pérdida realizada sobre lo financiado de
    los impagados del grado — sum(max(funded - total_pymnt, 0)) /
    sum(funded) —, con suelo en cero por préstamo: lo que se pagó
    incluye las recuperaciones, y un préstamo que pagó más de lo
    financiado no genera pérdida negativa. Si un grado no tuviera
    impagos, su LGD quedaría indefinida y el script se niega (no se
    inventa un 0).
    """
    defaults = _is_default(df["loan_status"])
    rows = []
    for grade, sub in df.groupby("grade", sort=True):
        n = len(sub)
        n_default = int(defaults.loc[sub.index].sum())
        if n_default == 0:
            raise ValueError(f"grado {grade}: sin impagos, LGD indefinida")
        charged = sub.loc[defaults.loc[sub.index]]
        realised_loss = (charged["funded_amnt"] - charged["total_pymnt"]).clip(
            lower=0
        ).sum()
        lgd = float(realised_loss) / float(charged["funded_amnt"].sum())
        # Variante secundaria: solo lo recuperado tras el castigo
        # contra todo lo financiado (la del tablero, ~92%).
        lgd_recoveries = 1.0 - (
            float(charged["recoveries"].sum())
            / float(charged["funded_amnt"].sum())
        )
        rows.append(
            {
                "grade": grade,
                "n": n,
                "impagos": n_default,
                "pd": n_default / n,
                "lgd": lgd,
                "lgd_recoveries": lgd_recoveries,
            }
        )
    return pd.DataFrame(rows)


def _largest_remainder(counts: pd.Series, total: int) -> dict:
    """Reparte `total` plazas en proporción a `counts`, por resto mayor.

    Cada estrato recibe el suelo de su cuota y las plazas que sobran
    van a los restos fraccionarios mayores (a igualdad de resto,
    al estrato más grande; si aún empata, por nombre: determinista).
    """
    n_source = int(counts.sum())
    quotas = total * counts / n_source
    floors = quotas.map(math.floor).astype(int)
    assigned = floors.to_dict()
    remaining = total - int(floors.sum())
    remainders = (quotas - floors).sort_values(ascending=False)
    order = sorted(
        remainders.index,
        key=lambda s: (-remainders[s], -counts[s], str(s)),
    )
    for status in order[:remaining]:
        assigned[status] += 1
    return assigned


def sample(df: pd.DataFrame, n: int, seed: int) -> pd.DataFrame:
    """Muestra estratificada por loan_status, semilla fija.

    Cada estrato se sortea de sus filas en el orden del archivo, con
    la misma semilla: el resultado es reproducible préstamo a préstamo.
    """
    counts = df["loan_status"].value_counts()
    allocation = _largest_remainder(counts, n)
    parts = []
    for status, k in sorted(allocation.items()):
        if k == 0:
            continue
        group = df.loc[df["loan_status"] == status]
        parts.append(group.sample(n=k, random_state=seed))
    out = pd.concat(parts)
    return out.sort_index()


def build_sample(df: pd.DataFrame, calibration: pd.DataFrame) -> pd.DataFrame:
    """Del DataFrame crudo al esquema canónico del ETL.

    El id es la posición del préstamo en el archivo original; la PD y
    la LGD son las del grado, medidas sobre el archivo completo.
    """
    cal = calibration.set_index("grade")
    out = pd.DataFrame(
        {
            "id_credito": [
                f"LC-{i:06d}" for i in df.index
            ],
            "segmento": df["grade"].astype(str).to_numpy(),
            "ead": df["funded_amnt"].astype(float).to_numpy(),
            "pd": df["grade"].map(cal["pd"]).astype(float).to_numpy(),
            "lgd": df["grade"].map(cal["lgd"]).astype(float).to_numpy(),
            "estatus": [
                "vencido" if late_or_default else "vigente"
                for late_or_default in (
                    _is_late(df["loan_status"]) | _is_default(df["loan_status"])
                )
            ],
        }
    )
    return out.sort_values("id_credito").reset_index(drop=True)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Prepara data/lendingclub_sample.csv desde el "
        "parquet de LendingClub."
    )
    parser.add_argument(
        "--source", default=str(DEFAULT_SOURCE),
        help="parquet de LendingClub (por defecto: el del workspace)",
    )
    parser.add_argument(
        "--output", default=None,
        help="CSV de salida (por defecto: data/lendingclub_sample.csv)",
    )
    parser.add_argument("--n", type=int, default=DEFAULT_N,
                        help="préstamos de la muestra (por defecto: 10000)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED,
                        help="semilla del muestreo (por defecto: 42)")
    args = parser.parse_args(argv)

    source = Path(args.source)
    if not source.is_file():
        print(f"no existe el archivo de origen: {source}", file=sys.stderr)
        return 2
    sha = _sha256(source)
    if sha != SOURCE_SHA256:
        print(
            "SHA-256 del origen no coincide con el documentado:\n"
            f"  esperado: {SOURCE_SHA256}\n  real:     {sha}",
            file=sys.stderr,
        )
        return 2

    df = pd.read_parquet(source).reset_index(drop=True)
    if len(df) != SOURCE_ROWS:
        print(
            f"el origen trae {len(df)} filas, se esperaban {SOURCE_ROWS}",
            file=sys.stderr,
        )
        return 2

    calibration = calibrate(df)
    sampled = sample(df, args.n, args.seed)
    cartera = build_sample(sampled, calibration)

    project_root = Path(__file__).resolve().parent.parent
    output = Path(args.output) if args.output else (
        project_root / "data" / "lendingclub_sample.csv"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    cartera.to_csv(output, index=False)

    print(f"origen: {source}")
    print(f"  {SOURCE_URL}")
    print(f"  SHA-256 {sha[:16]}... (verificado), {len(df)} préstamos")
    print("calibración por grado (archivo completo):")
    for row in calibration.itertuples(index=False):
        print(
            f"  grado {row.grade}: n={row.n:>6} impagos={row.impagos:>5} "
            f"PD={row.pd:.6f} LGD={row.lgd:.6f} "
            f"(sec. recoveries/funded: {row.lgd_recoveries:.6f})"
        )
    print(
        f"muestra: {len(cartera)} préstamos, estratificada por "
        f"loan_status, semilla {args.seed}"
    )
    for status, k in sorted(
        sampled["loan_status"].value_counts().items()
    ):
        print(f"  {status}: {k}")
    ead = float(cartera["ead"].sum())
    el = float((cartera["ead"] * cartera["pd"] * cartera["lgd"]).sum())
    vencida = float(cartera.loc[cartera["estatus"] == "vencido", "ead"].sum())
    pd_pond = float((cartera["ead"] * cartera["pd"]).sum() / ead)
    print(f"EAD total:        ${ead:,.2f}")
    print(f"Pérdida esperada: ${el:,.2f}")
    print(f"PD ponderada:     {pd_pond:.6f}")
    print(f"Cartera vencida:  ${vencida:,.2f}")
    print(f"Morosidad:        {100.0 * vencida / ead:.2f}%")
    print(f"escrito: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
