"""Testes unitários: regras econômicas Gold, CDI composto, mês parcial e meses consecutivos."""

from __future__ import annotations

import calendar
import unittest
from datetime import date
from decimal import Decimal
from uuid import uuid4

from brasildata.config import compute_history_window
from brasildata.layers.gold import (
    SilverObservation,
    build_latest_indicators,
    build_monthly_indicators,
    compound_daily_rates,
    is_consecutive_month,
)

RUN_ID_FIXTURE = uuid4()


def _obs(sgs_code: int, ref_date: date, value: str, mode: str = "LIVE") -> SilverObservation:
    source = "BCB_SGS_API" if mode == "LIVE" else "BCB_SGS_OFFLINE_SAMPLE"
    return SilverObservation(
        sgs_code=sgs_code,
        reference_date=ref_date,
        value=Decimal(value),
        source_name=source,
        execution_mode=mode,
    )


def _month_weekday_obs(
    sgs_code: int, year: int, month: int, value: str, mode: str = "LIVE"
) -> list[SilverObservation]:
    """Gera fixture com todos os dias úteis (seg-sex) de um mês fechado."""
    _, num_days = calendar.monthrange(year, month)
    return [
        _obs(sgs_code, date(year, month, d), value, mode=mode)
        for d in range(1, num_days + 1)
        if date(year, month, d).weekday() < 5
    ]


class TestGoldEconomicRules(unittest.TestCase):
    def test_history_window_starts_on_first_day_of_month(self) -> None:
        start, end = compute_history_window(lookback_months=12, reference_date=date(2026, 6, 17))
        self.assertEqual(start, date(2025, 6, 1))
        self.assertEqual(end, date(2026, 6, 17))

    def test_cdi_compounded_monthly_vs_partial_month(self) -> None:
        # 2 dias úteis com 0.05% a.d. -> ((1.0005 * 1.0005) - 1) * 100 = 0.100025%
        self.assertEqual(
            compound_daily_rates([Decimal("0.05"), Decimal("0.05")]),
            Decimal("0.100025"),
        )

        observations = (
            _month_weekday_obs(12, 2026, 4, "0.05")
            + _month_weekday_obs(12, 2026, 5, "0.04")
            + [_obs(12, date(2026, 6, 1), "0.04")]  # Mês parcial (as_of_date = 2026-06-15)
        )
        rows = build_monthly_indicators(
            observations,
            as_of_date=date(2026, 6, 15),
            run_id=RUN_ID_FIXTURE,
            window_start=date(2026, 4, 1),
        )
        by_month = {r.reference_month: r for r in rows}

        apr = by_month[date(2026, 4, 1)]
        may = by_month[date(2026, 5, 1)]
        jun = by_month[date(2026, 6, 1)]

        self.assertFalse(apr.is_partial_month)
        self.assertEqual(apr.period_status, "COMPLETE")
        self.assertEqual(apr.aggregation_method, "COMPOUNDED_MONTHLY")

        # Maio completo comparado com Abril completo (consecutivo) -> variação válida em p.p.
        self.assertFalse(may.is_partial_month)
        self.assertEqual(may.period_status, "COMPLETE")
        self.assertIsNotNone(may.mom_variation_abs)
        self.assertIsNone(may.mom_variation_pct)

        # Junho parcial: explicitamente marcado como PARTIAL e sem variação mensal vs Maio
        self.assertTrue(jun.is_partial_month)
        self.assertEqual(jun.period_status, "PARTIAL")
        self.assertEqual(jun.aggregation_method, "COMPOUNDED_MTD_PARTIAL")
        self.assertEqual(jun.unit, "% no mês (parcial)")
        self.assertIsNone(jun.mom_variation_abs)

    def test_d16_past_month_with_gap_is_unconfirmed_and_d12_mixed_provenance(self) -> None:
        # Mês encerrado (Abril) com apenas 2 observações -> lacuna relevante -> UNCONFIRMED
        gap_obs = [
            _obs(12, date(2026, 4, 1), "0.05", mode="OFFLINE"),
            _obs(12, date(2026, 4, 20), "0.05", mode="LIVE"),
        ]
        rows = build_monthly_indicators(
            gap_obs,
            as_of_date=date(2026, 6, 15),
            run_id=RUN_ID_FIXTURE,
            window_start=date(2026, 4, 1),
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].period_status, "UNCONFIRMED")
        self.assertTrue(rows[0].is_partial_month)
        self.assertEqual(rows[0].aggregation_method, "COMPOUNDED_MTD_PARTIAL")
        self.assertEqual(rows[0].execution_mode, "MIXED")
        self.assertEqual(rows[0].source_name, "BCB_SGS_MIXED")

    def test_variation_only_between_consecutive_months_and_dollar_pct(self) -> None:
        self.assertTrue(is_consecutive_month(date(2025, 12, 1), date(2026, 1, 1)))
        self.assertFalse(is_consecutive_month(date(2026, 1, 1), date(2026, 3, 1)))

        observations = [
            _obs(1, date(2026, 1, 30), "5.0000"),
            # Fevereiro ausente propositalmente (lacuna)
            _obs(1, date(2026, 3, 30), "5.5000"),
            _obs(1, date(2026, 4, 29), "5.2000"),
            _obs(1, date(2026, 4, 30), "6.0500"),
        ]
        rows = build_monthly_indicators(
            observations,
            as_of_date=date(2026, 5, 10),
            run_id=RUN_ID_FIXTURE,
            window_start=date(2026, 1, 1),
        )
        by_month = {r.reference_month: r for r in rows}

        # Março após Janeiro (não consecutivo) -> sem variação mensal
        self.assertIsNone(by_month[date(2026, 3, 1)].mom_variation_abs)
        self.assertIsNone(by_month[date(2026, 3, 1)].mom_variation_pct)

        # Abril após Março (consecutivo): fechamento 6.05 vs 5.50 -> +0.55 e +10.00%
        apr = by_month[date(2026, 4, 1)]
        self.assertEqual(apr.consolidated_value, Decimal("6.050000"))
        self.assertEqual(apr.avg_value, Decimal("5.625000"))
        self.assertEqual(apr.min_value, Decimal("5.200000"))
        self.assertEqual(apr.max_value, Decimal("6.050000"))
        self.assertEqual(apr.mom_variation_abs, Decimal("0.550000"))
        self.assertEqual(apr.mom_variation_pct, Decimal("10.000000"))

    def test_latest_indicators_preserve_original_units_and_deltas(self) -> None:
        observations = [
            _obs(12, date(2026, 5, 4), "0.0400"),
            _obs(12, date(2026, 5, 5), "0.0450"),
            _obs(1, date(2026, 5, 4), "5.0000"),
            _obs(1, date(2026, 5, 5), "5.2500"),
        ]
        latest = {r.sgs_code: r for r in build_latest_indicators(observations, run_id=RUN_ID_FIXTURE)}

        self.assertEqual(latest[12].unit, "% a.d.")
        self.assertEqual(latest[12].delta_abs, Decimal("0.005000"))
        self.assertIsNone(latest[12].delta_pct)

        self.assertEqual(latest[1].unit, "R$/USD")
        self.assertEqual(latest[1].delta_abs, Decimal("0.250000"))
        self.assertEqual(latest[1].delta_pct, Decimal("5.000000"))


if __name__ == "__main__":
    unittest.main()

