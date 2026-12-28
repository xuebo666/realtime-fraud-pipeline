"""Unit tests for spark_jobs/transforms.py on small hand-made batches."""

from datetime import datetime
from decimal import Decimal

from conftest import event

from spark_jobs.transforms import add_rule_flags, latest_per_txn, parse_events


# --- parse_events ---------------------------------------------------------------------------------
def test_valid_insert_is_parsed_with_exact_types(bronze_df):
    good, bad = parse_events(bronze_df([event("T1", 10, amount="9839.64")]))
    assert bad.count() == 0
    row = good.collect()[0]
    assert row.txn_ref == "T1" and row.op == "c" and row.lsn == 10
    assert row.amount == Decimal("9839.64")                       # exact decimal, not a float
    assert row.event_time == datetime(2026, 1, 1, 0, 0, 1, 461383)  # session time zone is UTC
    assert row.cdc_ts is not None


def test_garbage_goes_to_dlq_with_a_reason(bronze_df):
    good, bad = parse_events(bronze_df([
        "this is not json",
        '{"op":"c","after":{"txn_ref":null}}',
        None,
        event("T1", 10, amount="abc"),
        event("T2", 11, op="x"),
    ]))
    assert good.count() == 0
    reasons = sorted(r.error_reason for r in bad.collect())
    assert reasons == sorted([
        "not a CDC event (invalid JSON or no 'after')",
        "missing txn_ref",
        "empty message",
        "bad or missing amount",
        "missing or unexpected op",
    ])


def test_good_and_bad_rows_are_split(bronze_df):
    good, bad = parse_events(bronze_df([event("T1", 10), "oops", event("T2", 11)]))
    assert (good.count(), bad.count()) == (2, 1)


# --- latest_per_txn -------------------------------------------------------------------------------
def test_newest_lsn_wins_and_duplicates_collapse(bronze_df):
    good, _ = parse_events(bronze_df([
        event("T1", 10, status="PENDING", txn_id=1),
        event("T1", 12, status="PENDING", txn_id=2),            # client retry: same txn_ref, new txn_id
        event("T1", 20, op="u", status="COMPLETED", txn_id=1),  # status update
        event("T2", 15),
    ]))
    rows = {r.txn_ref: r for r in latest_per_txn(good).collect()}
    assert set(rows) == {"T1", "T2"}
    assert rows["T1"].status == "COMPLETED" and rows["T1"].lsn == 20


def test_arrival_order_does_not_matter(bronze_df):
    good, _ = parse_events(bronze_df([
        event("T1", 20, op="u", status="REVERSED"),             # update arrives first
        event("T1", 10, status="PENDING"),
    ]))
    assert latest_per_txn(good).collect()[0].status == "REVERSED"


# --- add_rule_flags -------------------------------------------------------------------------------
def _flags(bronze_df, **kw):
    good, _ = parse_events(bronze_df([event("T1", 1, **kw)]))
    return add_rule_flags(good, large_threshold=1_000_000).collect()[0]


def test_large_transfer(bronze_df):
    r = _flags(bronze_df, type_="TRANSFER", amount="2000000.00", old_balance_orig="5000000.00",
               new_balance_orig="3000000.00")
    assert r.flag_large_transfer and r.is_flagged and not r.flag_account_drained


def test_large_payment_is_not_risky(bronze_df):
    r = _flags(bronze_df, type_="PAYMENT", amount="2000000.00", name_dest="M1")
    assert not r.flag_large_transfer and not r.is_flagged


def test_account_drained(bronze_df):
    r = _flags(bronze_df, type_="CASH_OUT", amount="181.00", old_balance_orig="181.00", new_balance_orig="0.00")
    assert r.flag_account_drained and r.is_flagged


def test_zero_amount_is_not_drained(bronze_df):
    r = _flags(bronze_df, type_="CASH_OUT", amount="0.00", old_balance_orig="0.00", new_balance_orig="0.00")
    assert not r.flag_account_drained


def test_balance_mismatch_is_flagged_but_not_fraud(bronze_df):
    r = _flags(bronze_df, type_="TRANSFER", amount="100.00", old_balance_orig="500.00", new_balance_orig="500.00")
    assert r.flag_balance_mismatch and not r.is_flagged


def test_correct_deposit_is_not_a_mismatch(bronze_df):
    # CASH_IN raises the sender's balance: 500 + 100 = 600 is correct, not a mismatch
    r = _flags(bronze_df, type_="CASH_IN", amount="100.00", old_balance_orig="500.00", new_balance_orig="600.00")
    assert not r.flag_balance_mismatch


def test_wrong_deposit_is_a_mismatch(bronze_df):
    r = _flags(bronze_df, type_="CASH_IN", amount="100.00", old_balance_orig="500.00", new_balance_orig="400.00")
    assert r.flag_balance_mismatch and not r.is_flagged


def test_normal_transaction_has_no_flags(bronze_df):
    r = _flags(bronze_df)                                       # 500 - 100 = 400, small amount
    assert not any([r.flag_large_transfer, r.flag_account_drained, r.flag_balance_mismatch, r.is_flagged])
