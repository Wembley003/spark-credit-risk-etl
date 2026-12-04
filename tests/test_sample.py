"""Pruebas de la muestra de LendingClub (la entrada del ETL).

Estas pruebas no usan el ETL: leen el CSV y contrastan sus cifras
contra la calibración medida sobre el archivo completo de 50,000
préstamos (``scripts/prepare_lendingclub_sample.py``). Si alguien
regenera la muestra con otra semilla, otro tamaño u otra calibración,
alguna de estas pruebas se cae y hay que actualizar las cifras con
conocimiento de causa, no por accidente.
"""

import csv
from collections import Counter
from pathlib import Path

import pytest

DATA = Path(__file__).resolve().parent.parent / "data" / "lendingclub_sample.csv"

# PD y LGD por grado, medidas sobre el archivo completo de 50,000
# préstamos de LendingClub (impago = Charged Off o Default; LGD =
# pérdida realizada sobre lo financiado de los impagados del grado:
# sum(max(funded - total_pymnt, 0)) / sum(funded), con total_pymnt
# incluyendo las recuperaciones). Redondeadas a 6 decimales; el CSV
# trae la precisión completa.
CALIBRACION = {
    "A": (0.060145, 0.439452),
    "B": (0.128219, 0.455507),
    "C": (0.219086, 0.467073),
    "D": (0.294832, 0.465330),
    "E": (0.372311, 0.454155),
    "F": (0.428816, 0.487416),
    "G": (0.439655, 0.467932),
}

# Préstamos por grado en la muestra (estratificada por loan_status,
# semilla 42): el reparto por grado sale del sorteo, así que estos
# conteos son el resultado documentado, no una cuota fijada.
CONTEOS_GRADO = {
    "A": 1759, "B": 2870, "C": 2778, "D": 1526,
    "E": 742, "F": 234, "G": 91,
}


def _leer():
    with open(DATA, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_muestra_10000_prestamos_7_grados():
    filas = _leer()
    assert len(filas) == 10_000
    assert Counter(r["segmento"] for r in filas) == CONTEOS_GRADO
    # El id es la posición del préstamo en el archivo original.
    assert all(
        r["id_credito"].startswith("LC-") and len(r["id_credito"]) == 9
        for r in filas
    )


def test_ids_unicos_y_estatus_conocidos():
    filas = _leer()
    assert len({r["id_credito"] for r in filas}) == 10_000
    assert all(r["id_credito"].startswith("LC-") for r in filas)
    assert set(r["estatus"] for r in filas) == {"vigente", "vencido"}
    vencidos = sum(1 for r in filas if r["estatus"] == "vencido")
    assert vencidos == 2136  # 1,940 castigados + 196 en mora


def test_pd_y_lgd_son_las_de_su_grado():
    filas = _leer()
    for r in filas:
        pd, lgd = CALIBRACION[r["segmento"]]
        assert float(r["pd"]) == pytest.approx(pd, abs=1e-6)
        assert float(r["lgd"]) == pytest.approx(lgd, abs=1e-6)


def test_cifras_de_la_muestra():
    filas = _leer()
    ead = sum(float(r["ead"]) for r in filas)
    el = sum(
        float(r["ead"]) * float(r["pd"]) * float(r["lgd"]) for r in filas
    )
    vencida = sum(
        float(r["ead"]) for r in filas if r["estatus"] == "vencido"
    )
    pd_pond = sum(float(r["ead"]) * float(r["pd"]) for r in filas) / ead
    assert ead == pytest.approx(144_768_200.0)
    assert el == pytest.approx(13_646_385.34)
    assert pd_pond == pytest.approx(0.2038, abs=1e-4)
    assert vencida == pytest.approx(33_260_900.0)
    assert 100 * vencida / ead == pytest.approx(22.98, abs=0.01)
