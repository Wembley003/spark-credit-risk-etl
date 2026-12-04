"""Pruebas de la implementación de referencia (pandas, sin Spark).

Estas son las que corren en cualquier máquina, con o sin Java: si
Spark no está disponible, al menos esta versión deja verificar que el
cálculo está bien.
"""

from pathlib import Path

import pytest

from spark_credit_risk_etl import reference_impl

DATA = Path(__file__).resolve().parent.parent / "data" / "lendingclub_sample.csv"


def test_carga_10000_creditos():
    df = reference_impl.load_portfolio(DATA)
    assert len(df) == 10_000
    assert list(df.columns) == ["id_credito", "segmento", "ead", "pd", "lgd", "estatus"]


def test_validacion_pasa_con_la_muestra():
    df = reference_impl.load_portfolio(DATA)
    assert reference_impl.validate(df) == []


def test_validacion_atrapa_lgd_negativa():
    df = reference_impl.load_portfolio(DATA).copy()
    df.loc[0, "lgd"] = -0.1
    issues = reference_impl.validate(df)
    assert any("lgd" in i for i in issues)


def test_resumen_cifras_exactas():
    df = reference_impl.add_expected_loss(reference_impl.load_portfolio(DATA))
    resumen = reference_impl.portfolio_summary(df)
    assert resumen["numero_creditos"] == 10_000
    assert resumen["ead_total"] == pytest.approx(144_768_200.0)
    assert resumen["perdida_esperada_total"] == pytest.approx(13_646_385.34)
    assert resumen["pd_ponderada"] == pytest.approx(0.2038, abs=1e-4)
    assert resumen["morosidad_pct"] == pytest.approx(22.98, abs=0.01)


def test_segmentos_suman_al_total():
    df = reference_impl.add_expected_loss(reference_impl.load_portfolio(DATA))
    resumen = reference_impl.portfolio_summary(df)
    segmentos = reference_impl.segment_summary(df)
    assert len(segmentos) == 7
    assert list(segmentos["segmento"]) == ["A", "B", "C", "D", "E", "F", "G"]
    assert segmentos["ead_total"].sum() == pytest.approx(resumen["ead_total"])
    assert segmentos["perdida_esperada_total"].sum() == pytest.approx(
        resumen["perdida_esperada_total"]
    )


def test_buckets_pd_cubren_toda_la_cartera():
    df = reference_impl.add_pd_bucket(
        reference_impl.add_expected_loss(reference_impl.load_portfolio(DATA))
    )
    buckets = reference_impl.pd_bucket_summary(df)
    assert buckets["numero_creditos"].sum() == 10_000
    assert buckets["ead_total"].sum() == pytest.approx(144_768_200.0)
    # En LendingClub no hay préstamos casi sin riesgo: el grado A
    # (PD 6.01%) es el único que cae en 5-10% y todo lo demás
    # (grados B–G, PD 12.8%–44.0%) está en la cola >=10%.
    assert set(buckets["pd_bucket"]) == {"5-10%", ">=10%"}
    cola = buckets.loc[buckets["pd_bucket"] == ">=10%", "ead_total"].iloc[0]
    assert cola == pytest.approx(120_664_825.0)
    bajo = buckets.loc[buckets["pd_bucket"] == "5-10%", "ead_total"].iloc[0]
    assert bajo == pytest.approx(24_103_375.0)
    cola_el = buckets.loc[
        buckets["pd_bucket"] == ">=10%", "perdida_esperada_total"
    ].iloc[0]
    assert cola_el == pytest.approx(13_009_311.62)
    bajo_el = buckets.loc[
        buckets["pd_bucket"] == "5-10%", "perdida_esperada_total"
    ].iloc[0]
    assert bajo_el == pytest.approx(637_073.71)
