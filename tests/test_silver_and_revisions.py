"""Testes unitários: normalização Silver, revisões A->B->A e prioridade LIVE sobre OFFLINE."""

from __future__ import annotations

import unittest
from datetime import date, datetime, timezone
from decimal import Decimal

from brasildata.layers.bronze import (
    BronzeVersionRecord,
    compute_payload_hash,
    select_effective_bronze_versions,
)
from brasildata.layers.silver import (
    evaluate_series_quality,
    parse_bcb_date,
    parse_economic_decimal,
    resolve_silver_candidates,
    validate_and_normalize_record,
)

# Fixture de referência para testes unitários (sem dependência de relógio do sistema)
TEST_TODAY = date(2026, 6, 15)


def _make_bronze_fixture(
    *,
    rec_id: int,
    sgs_code: int,
    raw_date: str,
    raw_value: str,
    execution_mode: str = "LIVE",
    ingested_at: datetime | None = None,
    last_seen_at: datetime | None = None,
) -> BronzeVersionRecord:
    base_ts = ingested_at or datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
    seen_ts = last_seen_at or base_ts
    source_name = "BCB_SGS_API" if execution_mode == "LIVE" else "BCB_SGS_OFFLINE_SAMPLE"
    return BronzeVersionRecord(
        id=rec_id,
        sgs_code=sgs_code,
        raw_date=raw_date,
        raw_value=raw_value,
        source_name=source_name,
        execution_mode=execution_mode,
        ingested_at=base_ts,
        last_seen_at=seen_ts,
    )


class TestSilverNormalizationAndValidation(unittest.TestCase):
    def test_parse_bcb_date_valid_and_invalid(self) -> None:
        self.assertEqual(parse_bcb_date("15/06/2026"), date(2026, 6, 15))
        with self.assertRaises(ValueError):
            parse_bcb_date("2026-06-15")
        with self.assertRaises(ValueError):
            parse_bcb_date("31/02/2026")
        with self.assertRaises(ValueError):
            parse_bcb_date("")

    def test_parse_economic_decimal_and_reject_invalid(self) -> None:
        self.assertEqual(parse_economic_decimal("10.50"), Decimal("10.500000"))
        self.assertEqual(parse_economic_decimal("-0,15"), Decimal("-0.150000"))
        for bad in (None, "", "   ", "NaN", "Infinity", "abc", True):
            with self.assertRaises(ValueError):
                parse_economic_decimal(bad)

    def test_reject_future_date(self) -> None:
        rec = _make_bronze_fixture(rec_id=1, sgs_code=432, raw_date="16/06/2026", raw_value="10.50")
        cand, rej = validate_and_normalize_record(rec, reference_today=TEST_TODAY)
        self.assertIsNone(cand)
        self.assertIsNotNone(rej)
        assert rej is not None
        self.assertEqual(rej.reason, "future_date")

    def test_reject_unknown_indicator_and_non_positive_dollar(self) -> None:
        unknown = _make_bronze_fixture(rec_id=1, sgs_code=9999, raw_date="10/06/2026", raw_value="1.0")
        _, rej_unknown = validate_and_normalize_record(unknown, reference_today=TEST_TODAY)
        self.assertIsNotNone(rej_unknown)
        assert rej_unknown is not None
        self.assertEqual(rej_unknown.reason, "unknown_indicator")

        zero_usd = _make_bronze_fixture(rec_id=2, sgs_code=1, raw_date="10/06/2026", raw_value="0")
        _, rej_usd = validate_and_normalize_record(zero_usd, reference_today=TEST_TODAY)
        self.assertIsNotNone(rej_usd)
        assert rej_usd is not None
        self.assertEqual(rej_usd.reason, "non_positive_value")

    def test_allow_negative_ipca_and_igpm_deflation(self) -> None:
        ipca = _make_bronze_fixture(rec_id=1, sgs_code=433, raw_date="01/05/2026", raw_value="-0.12")
        igpm = _make_bronze_fixture(rec_id=2, sgs_code=189, raw_date="01/05/2026", raw_value="-0.45")

        cand_ipca, rej_ipca = validate_and_normalize_record(ipca, reference_today=TEST_TODAY)
        cand_igpm, rej_igpm = validate_and_normalize_record(igpm, reference_today=TEST_TODAY)

        self.assertIsNone(rej_ipca)
        self.assertIsNone(rej_igpm)
        assert cand_ipca is not None and cand_igpm is not None
        self.assertEqual(cand_ipca.value, Decimal("-0.120000"))
        self.assertEqual(cand_igpm.value, Decimal("-0.450000"))


class TestBronzeRevisionsAndLivePriority(unittest.TestCase):
    def test_revision_sequence_a_to_b_to_a_selects_latest_observed_a(self) -> None:
        t1 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 6, 2, 10, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 6, 3, 10, 0, tzinfo=timezone.utc)

        # A foi inserido primeiro em t1, mas reobservado em t3 após B (t2)
        ver_a = _make_bronze_fixture(
            rec_id=1, sgs_code=1, raw_date="01/06/2026", raw_value="5.1000",
            execution_mode="LIVE", ingested_at=t1, last_seen_at=t3,
        )
        ver_b = _make_bronze_fixture(
            rec_id=2, sgs_code=1, raw_date="01/06/2026", raw_value="5.2500",
            execution_mode="LIVE", ingested_at=t2, last_seen_at=t2,
        )

        self.assertNotEqual(
            compute_payload_hash(1, "01/06/2026", "5.1000"),
            compute_payload_hash(1, "01/06/2026", "5.2500"),
        )
        winners = select_effective_bronze_versions([ver_a, ver_b])
        self.assertEqual(winners[(1, "01/06/2026")].raw_value, "5.1000")

        candidates, rejected = resolve_silver_candidates([ver_a, ver_b], reference_today=TEST_TODAY)
        self.assertEqual(len(rejected), 0)
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].value, Decimal("5.100000"))

    def test_live_always_has_priority_over_offline_even_if_offline_is_newer(self) -> None:
        t_live = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
        t_offline_later = datetime(2026, 6, 10, 10, 0, tzinfo=timezone.utc)

        live_rec = _make_bronze_fixture(
            rec_id=1, sgs_code=432, raw_date="01/06/2026", raw_value="10.75",
            execution_mode="LIVE", ingested_at=t_live, last_seen_at=t_live,
        )
        offline_rec = _make_bronze_fixture(
            rec_id=2, sgs_code=432, raw_date="01/06/2026", raw_value="10.50",
            execution_mode="OFFLINE", ingested_at=t_offline_later, last_seen_at=t_offline_later,
        )

        candidates, rejected = resolve_silver_candidates(
            [offline_rec, live_rec], reference_today=TEST_TODAY
        )
        self.assertEqual(len(rejected), 0)
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].execution_mode, "LIVE")
        self.assertEqual(candidates[0].value, Decimal("10.750000"))

    def test_d11_all_rejected_single_required_series_fails(self) -> None:
        valid_selic = _make_bronze_fixture(
            rec_id=1, sgs_code=432, raw_date="10/06/2026", raw_value="10.50"
        )
        invalid_usd = _make_bronze_fixture(
            rec_id=2, sgs_code=1, raw_date="10/06/2026", raw_value="-5.00"
        )
        candidates, rejected = resolve_silver_candidates(
            [valid_selic, invalid_usd], reference_today=TEST_TODAY
        )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(len(rejected), 1)
        with self.assertRaises(ValueError):
            evaluate_series_quality(candidates, rejected)

    def test_d21_empty_required_series_fails_when_require_non_empty(self) -> None:
        valid_selic = _make_bronze_fixture(
            rec_id=1, sgs_code=432, raw_date="10/06/2026", raw_value="10.50"
        )
        candidates, rejected = resolve_silver_candidates([valid_selic], reference_today=TEST_TODAY)
        # Em janela curta (require_non_empty=False), séries ausentes são EMPTY_LEGITIMATE
        report = evaluate_series_quality(candidates, rejected, require_non_empty=False)
        self.assertEqual(report[432]["status"], "OK")
        self.assertEqual(report[433]["status"], "EMPTY_LEGITIMATE")
        # Em janela de 12 meses (require_non_empty=True), série obrigatória vazia falha
        with self.assertRaises(ValueError):
            evaluate_series_quality(candidates, rejected, require_non_empty=True)


if __name__ == "__main__":
    unittest.main()

