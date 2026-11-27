import os
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from app import core  # noqa: E402
from app.db import (  # noqa: E402
    connect,
    init_primary,
    init_replica,
    parse_drop_rules,
    parse_fail_rules,
)


class CommitCounter:
    """Connection wrapper counting explicit SQLite write transactions.

    Only top-level ``BEGIN``/``COMMIT`` pairs count: SAVEPOINTs used to
    isolate individual batches are nested and must not inflate the number of
    write transactions.
    """

    def __init__(self, conn):
        self.conn = conn
        self.commit_count = 0
        self._depth = 0

    def execute(self, sql, params=()):
        token = sql.lstrip().upper()
        if token.startswith("BEGIN"):
            if self._depth == 0:
                self.commit_count += 1
            self._depth += 1
        elif token.startswith("COMMIT"):
            self._depth -= 1
        elif token.startswith("ROLLBACK") and "TO" not in token:
            self._depth = max(0, self._depth - 1)
        return self.conn.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self.conn, name)


@pytest.fixture()
def dbs(tmp_path):
    primary = connect(str(tmp_path / "primary.db"))
    replica = connect(str(tmp_path / "replica.db"))
    init_primary(primary)
    init_replica(replica)
    yield primary, replica
    primary.close()
    replica.close()


@pytest.fixture()
def app(tmp_path):
    application = create_app(
        {
            "TESTING": True,
            "SECRET_KEY": "test",
            "PRIMARY_DB": str(tmp_path / "primary.db"),
            "REPLICA_DB": str(tmp_path / "replica.db"),
            "DROP_RULES": '{"3": ["WB1008"]}',
            "AUTO_SEED": False,
            "FAULTS": None,
        }
    )
    yield application


@pytest.fixture()
def client(app):
    return app.test_client()


def seed(primary):
    """Mirror the app's sample layout: 3 intake batches + rule change + tail."""
    core.create_commit(
        primary,
        [
            core.Change("WB1001", "upsert", "已揽收", "上海-张先生"),
            core.Change("WB1002", "upsert", "已揽收", "北京-李女士"),
            core.Change("WB1003", "upsert", "运输中", "广州-王先生"),
            core.Change("WB1004", "upsert", "运输中", "深圳-赵女士"),
        ],
        note="首批入库",
    )
    core.create_commit(
        primary,
        [
            core.Change("WB1005", "upsert", "派送中", "杭州-钱先生"),
            core.Change("WB1006", "upsert", "派送中", "成都-孙女士"),
            core.Change("WB1007", "upsert", "已签收", "武汉-周先生"),
        ],
        note="二批入库",
    )
    core.create_commit(
        primary,
        [
            core.Change("WB1008", "upsert", "已签收", "南京-吴女士"),
            core.Change("WB1009", "upsert", "已签收", "西安-郑先生"),
            core.Change("WB1010", "upsert", "异常", "重庆-冯女士"),
        ],
        note="三批入库",
    )
    core.create_commit(
        primary,
        [
            core.Change("WB1003", "upsert", "已签收", "广州-王先生"),
            core.Change("WB1006", "upsert", "已签收", "成都-孙女士"),
            core.Change("WB1009", "upsert", "派送中", "西安-郑先生"),
        ],
        note="规则换版：状态回填",
    )
    core.create_commit(
        primary,
        [
            core.Change("WB1011", "upsert", "已揽收", "苏州-陈先生"),
            core.Change("WB1012", "upsert", "运输中", "天津-褚女士"),
        ],
        note="换版后新增",
    )


FAULTS = {3: {"WB1008": {"drop": True}}}


# --------------------------------------------------------------------------
# Range parsing
# --------------------------------------------------------------------------

def test_parse_range_numeric():
    r = core.parse_range("WB1001", "WB1010")
    assert r.contains("WB1005")
    assert not r.contains("WB1011")
    assert not r.contains("XX1005")


def test_parse_range_lexical_fallback():
    r = core.parse_range("A-01", "A-09")
    assert r.contains("A-05")
    assert not r.contains("B-05")


def test_parse_range_rejects_inverted():
    with pytest.raises(core.CoreError):
        core.parse_range("WB1010", "WB1001")


# --------------------------------------------------------------------------
# Primary writes
# --------------------------------------------------------------------------

def test_create_commit_materialises_state(dbs):
    primary, _ = dbs
    n = core.create_commit(primary, [core.Change("WB1", "upsert", "已揽收")])
    assert n == 1
    row = primary.execute("SELECT status, updated_commit FROM waybills WHERE waybill_no='WB1'").fetchone()
    assert row["status"] == "已揽收"
    assert row["updated_commit"] == 1


def test_delete_removes_materialised_row(dbs):
    primary, _ = dbs
    core.create_commit(primary, [core.Change("WB1", "upsert", "已揽收")])
    core.create_commit(primary, [core.Change("WB1", "delete")])
    assert primary.execute("SELECT COUNT(*) c FROM waybills").fetchone()["c"] == 0


def test_commit_validation():
    class Dummy:
        def execute(self, *a, **k):
            raise AssertionError("should not execute")
    with pytest.raises(core.CoreError):
        core.create_commit(Dummy(), [])


# --------------------------------------------------------------------------
# Replica advancement
# --------------------------------------------------------------------------

def test_advance_is_one_commit_per_call(dbs):
    primary, replica = dbs
    seed(primary)
    r1 = core.advance_one(primary, replica, FAULTS)
    assert r1.applied and r1.commit_no == 1
    assert core.replica_position(replica)["applied_commit"] == 1
    # commit 3 drops one row but still advances (silent gap)
    core.advance_one(primary, replica, FAULTS)
    r3 = core.advance_one(primary, replica, FAULTS)
    assert r3.commit_no == 3
    assert r3.rows_dropped == ["WB1008"]
    assert core.replica_position(replica)["applied_commit"] == 3


def test_advance_stops_at_head(dbs):
    primary, replica = dbs
    seed(primary)
    for _ in range(5):
        core.advance_one(primary, replica, FAULTS)
    result = core.advance_one(primary, replica, FAULTS)
    assert not result.applied
    assert core.replica_position(replica)["applied_commit"] == 5


# --------------------------------------------------------------------------
# Reconciliation
# --------------------------------------------------------------------------

def test_pending_when_replica_behind(dbs):
    primary, replica = dbs
    seed(primary)
    core.advance_one(primary, replica, FAULTS)  # applied 1, head 5
    result = core.reconcile(primary, replica, 3, core.parse_range("WB1001", "WB1010"))
    assert result.pending
    assert result.total_problems == 0  # no verdict attempted
    assert result.applied_commit == 1


def test_detects_missing_waybill_when_caught_up(dbs):
    primary, replica = dbs
    seed(primary)
    for _ in range(5):
        core.advance_one(primary, replica, FAULTS)
    result = core.reconcile(primary, replica, 3, core.parse_range("WB1001", "WB1010"))
    assert not result.pending
    assert [m["waybill_no"] for m in result.missing] == ["WB1008"]
    assert result.extra == []
    assert result.status_mismatch == []


def test_detects_status_mismatch(dbs):
    primary, replica = dbs
    core.create_commit(primary, [core.Change("WB1", "upsert", "已揽收")])
    faults = {1: {"WB1": {"status": "已签收"}}}
    core.advance_one(primary, replica, faults)
    result = core.reconcile(primary, replica, 1, core.parse_range("WB1", "WB1"))
    assert len(result.status_mismatch) == 1
    assert result.status_mismatch[0]["primary_status"] == "已揽收"
    assert result.status_mismatch[0]["replica_status"] == "已签收"


def test_detects_extra_waybill(dbs):
    primary, replica = dbs
    core.create_commit(primary, [core.Change("WB1", "upsert", "已揽收")])
    faults = {1: {"WB9": {"extra": {"status": "已签收"}}}}
    core.advance_one(primary, replica, faults)
    result = core.reconcile(primary, replica, 1, core.parse_range("WB1", "WB9"))
    assert [e["waybill_no"] for e in result.extra] == ["WB9"]


def test_result_is_stable_as_primary_moves_on(dbs):
    primary, replica = dbs
    seed(primary)
    for _ in range(3):
        core.advance_one(primary, replica, FAULTS)
    before = core.reconcile(primary, replica, 3, core.parse_range("WB1001", "WB1010"))
    # Primary keeps accepting new commits; replica keeps advancing.
    core.create_commit(primary, [core.Change("WB1008", "upsert", "已签收", "南京-吴女士")])
    core.advance_one(primary, replica, FAULTS)
    after = core.reconcile(primary, replica, 3, core.parse_range("WB1001", "WB1010"))
    assert before.total_problems == after.total_problems == 1
    assert [m["waybill_no"] for m in after.missing] == ["WB1008"]


def test_range_excludes_out_of_scope_waybills(dbs):
    primary, replica = dbs
    seed(primary)
    for _ in range(5):
        core.advance_one(primary, replica, FAULTS)
    # WB1008 missing, but range ends at WB1007 -> no problem reported.
    result = core.reconcile(primary, replica, 3, core.parse_range("WB1001", "WB1007"))
    assert result.total_problems == 0


def test_reconcile_rejects_bad_commit(dbs):
    primary, replica = dbs
    seed(primary)
    with pytest.raises(core.CoreError):
        core.reconcile(primary, replica, 99, core.parse_range("WB1001", "WB1010"))


# --------------------------------------------------------------------------
# Drop rule parsing
# --------------------------------------------------------------------------

def test_parse_drop_rules_default():
    assert parse_drop_rules(None) == {3: {"WB1008"}}


def test_parse_drop_rules_custom():
    assert parse_drop_rules('{"2": ["A", "B"]}') == {2: {"A", "B"}}


def test_parse_drop_rules_empty_disables_defect():
    # "" means "no drops", distinct from None (use sample defect).
    assert parse_drop_rules("") == {}


def test_faithful_replica_reconciles_clean(dbs):
    primary, replica = dbs
    seed(primary)
    for _ in range(5):
        core.advance_one(primary, replica, {})  # no faults at all
    for commit in (1, 3, 5):
        result = core.reconcile(primary, replica, commit, core.parse_range("WB1001", "WB1012"))
        assert not result.pending
        assert result.total_problems == 0, (commit, result)


# --------------------------------------------------------------------------
# HTTP flow
# --------------------------------------------------------------------------

def test_web_flow_pending_then_report(client):
    client.post("/primary/bulk")
    # Advance only to commit 1.
    client.post("/replica/advance", data={"steps": "1"})
    page = client.get("/reconcile?commit=3&lo=WB1001&hi=WB1010")
    assert "未追到核对点" in page.get_data(as_text=True)

    # Advance to the chosen commit, then reconcile.
    client.post("/reconcile/advance-and-check", data={"commit": "3", "lo": "WB1001", "hi": "WB1010"})
    page = client.get("/reconcile?commit=3&lo=WB1001&hi=WB1010")
    body = page.get_data(as_text=True)
    assert "未追到核对点" not in body
    assert "已覆盖核对点" in body
    assert "WB1008" in body
    assert "少单" in body


def test_web_seed_creates_five_commits(client):
    client.post("/primary/bulk")
    page = client.get("/")
    assert "#5" in page.get_data(as_text=True)


# --------------------------------------------------------------------------
# Merged write transactions (multi-batch advancement)
# --------------------------------------------------------------------------

def seed_n_commits(primary, n):
    """Create ``n`` single-row primary commits (WB2001..)."""
    for i in range(1, n + 1):
        core.create_commit(
            primary,
            [core.Change(f"WB2{i:03d}", "upsert", "运输中", f"测试-{i}")],
            note=f"积压批 {i}",
        )


def test_twenty_batches_cost_at_most_two_write_transactions(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 20)
    counter = CommitCounter(replica)

    result = core.advance_many(primary, counter, 20, {})

    assert result.write_transactions == 1
    assert counter.commit_count <= 2
    assert len(result.applied_commits) == 20
    assert core.replica_position(replica)["applied_commit"] == 20


def test_advance_many_respects_batch_limit_and_caught_up(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 5)
    first = core.advance_many(primary, replica, 2, {})
    assert [b.commit_no for b in first.batches] == [1, 2]
    assert first.write_transactions == 1
    assert core.replica_position(replica)["applied_commit"] == 2

    rest = core.advance_many(primary, replica, 10, {})
    assert rest.applied_commits == [3, 4, 5]
    assert rest.caught_up is True
    assert core.replica_position(replica)["applied_commit"] == 5


def test_apply_log_keeps_commit_no_and_intra_batch_order(dbs):
    primary, replica = dbs
    seed(primary)
    core.advance_many(primary, replica, 5, FAULTS)

    rows = replica.execute(
        "SELECT commit_no, row_seq, waybill_no FROM apply_log"
        " ORDER BY commit_no, row_seq"
    ).fetchall()
    # Commit 1 has four rows numbered 1..4 in primary log order.
    commit1 = [(r["row_seq"], r["waybill_no"]) for r in rows if r["commit_no"] == 1]
    assert commit1 == [
        (1, "WB1001"),
        (2, "WB1002"),
        (3, "WB1003"),
        (4, "WB1004"),
    ]
    # Commit 3 drops WB1008: its line number is simply absent, order retained.
    commit3 = [(r["row_seq"], r["waybill_no"]) for r in rows if r["commit_no"] == 3]
    assert commit3 == [(2, "WB1009"), (3, "WB1010")]
    # The (commit_no, row_seq) pair is unique.
    pairs = replica.execute(
        "SELECT commit_no, row_seq, COUNT(*) c FROM apply_log"
        " GROUP BY commit_no, row_seq HAVING c > 1"
    ).fetchall()
    assert pairs == []


def test_advance_one_still_works_as_single_batch(dbs):
    primary, replica = dbs
    seed(primary)
    result = core.advance_one(primary, replica, FAULTS)
    assert result.applied and result.commit_no == 1
    assert core.replica_position(replica)["applied_commit"] == 1


# --------------------------------------------------------------------------
# Constraint rejection inside a batch
# --------------------------------------------------------------------------

def test_constraint_failure_rolls_back_only_failed_batch(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 6)
    # Batch 4 rejects one of its rows at the SQLite CHECK constraint.
    faults = {4: {"WB2004": {"fail": True}}}

    result = core.advance_many(primary, replica, 6, faults)

    blocked = result.blocked
    assert blocked is not None and blocked.commit_no == 4
    assert [b.commit_no for b in result.batches if b.ok] == [1, 2, 3]
    position = core.replica_position(replica)
    # Position never advanced past the failed batch.
    assert position["applied_commit"] == 3
    assert position["last_failed_commit"] == 4
    assert position["last_failed_waybill"] == "WB2004"
    # Nothing of batch 4 landed.
    assert replica.execute(
        "SELECT COUNT(*) c FROM apply_log WHERE commit_no = 4"
    ).fetchone()["c"] == 0
    assert replica.execute(
        "SELECT COUNT(*) c FROM waybills WHERE waybill_no = 'WB2004'"
    ).fetchone()["c"] == 0
    # Earlier batches sharing the same write transaction did land.
    assert replica.execute(
        "SELECT COUNT(*) c FROM apply_log WHERE commit_no <= 3"
    ).fetchone()["c"] == 3


def test_resume_starts_from_failed_batch(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 4)
    faults = {4: {"WB2004": {"fail": True}}}

    first = core.advance_many(primary, replica, 4, faults)
    assert first.blocked.commit_no == 4

    # Fault cleared: the next push resumes exactly at batch 4, no gaps.
    second = core.advance_many(primary, replica, 4, {})
    assert second.applied_commits == [4]
    assert second.blocked is None
    position = core.replica_position(replica)
    assert position["applied_commit"] == 4
    assert position["last_failed_commit"] is None
    assert replica.execute(
        "SELECT waybill_no FROM apply_log WHERE commit_no = 4 AND row_seq = 1"
    ).fetchone()["waybill_no"] == "WB2004"


def test_constraint_failure_uses_one_transaction_with_savepoints(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 5)
    faults = {3: {"WB2003": {"fail": True}}}
    counter = CommitCounter(replica)

    result = core.advance_many(primary, counter, 5, faults)

    assert result.blocked.commit_no == 3
    # One outer write transaction even though a batch was rolled back.
    assert counter.commit_count == 1
    assert result.write_transactions == 1


def test_reconcile_works_while_advancement_is_blocked(dbs):
    primary, replica = dbs
    seed_n_commits(primary, 6)
    faults = {4: {"WB2004": {"fail": True}}}
    core.advance_many(primary, replica, 6, faults)

    # A checkpoint already committed on the replica can be reconciled while
    # later batches are still blocked.
    ok = core.reconcile(primary, replica, 3, core.parse_range("WB2001", "WB2999"))
    assert not ok.pending
    assert ok.total_problems == 0

    # A checkpoint at or beyond the blocked batch is still pending.
    pending = core.reconcile(primary, replica, 4, core.parse_range("WB2001", "WB2999"))
    assert pending.pending
    assert pending.applied_commit == 3


def test_parse_fail_rules():
    assert parse_fail_rules(None) == {}
    assert parse_fail_rules("") == {}
    assert parse_fail_rules('{"6": ["WB1020"]}') == {6: {"WB1020"}}


# --------------------------------------------------------------------------
# HTTP flow for merged advancement and failures
# --------------------------------------------------------------------------

@pytest.fixture()
def fail_app(tmp_path):
    application = create_app(
        {
            "TESTING": True,
            "SECRET_KEY": "test",
            "PRIMARY_DB": str(tmp_path / "primary.db"),
            "REPLICA_DB": str(tmp_path / "replica.db"),
            "DROP_RULES": "",
            "FAIL_RULES": '{"3": ["WB1008"]}',
            "AUTO_SEED": False,
            "FAULTS": None,
        }
    )
    yield application


def test_web_advance_reports_blocking_batch_and_resumes(fail_app):
    client = fail_app.test_client()
    client.post("/primary/bulk")

    resp = client.post("/replica/advance", data={"steps": "5"}, follow_redirects=True)
    body = resp.get_data(as_text=True)
    assert "第 3 批写入被 SQLite 约束拒绝" in body
    # Batches 1-2 share the failed transaction but must remain effective.
    assert "前 2 批已生效" in body
    page = client.get("/").get_data(as_text=True)
    assert "推进受阻：第 3 批" in page
    assert "#2" in page

    # Clear the injected failure and resume from batch 3.
    fail_app.config["FAIL_RULES"] = ""
    client.post("/replica/advance", data={"steps": "5"}, follow_redirects=True)
    page = client.get("/").get_data(as_text=True)
    assert "推进受阻" not in page
    assert "已追平" in page


def test_web_reconcile_during_advancement(fail_app):
    client = fail_app.test_client()
    client.post("/primary/bulk")
    # First push blocks at batch 3; checkpoint 1 is already covered.
    client.post("/replica/advance", data={"steps": "5"})
    page = client.get("/reconcile?commit=1&lo=WB1001&hi=WB1012").get_data(as_text=True)
    assert "已覆盖核对点" in page
    pending = client.get("/reconcile?commit=4&lo=WB1001&hi=WB1012").get_data(as_text=True)
    assert "未追到核对点" in pending


def test_old_replica_schema_migrates_with_row_seq(tmp_path):
    """A replica DB created before row_seq existed upgrades without data loss."""
    db_path = str(tmp_path / "old-replica.db")
    raw = sqlite3.connect(db_path)
    raw.executescript(
        """
        CREATE TABLE apply_log (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            commit_no INTEGER NOT NULL,
            waybill_no TEXT NOT NULL,
            op TEXT NOT NULL CHECK (op IN ('upsert','delete')),
            status TEXT, consignee TEXT
        );
        CREATE TABLE waybills (
            waybill_no TEXT PRIMARY KEY, status TEXT NOT NULL,
            consignee TEXT, updated_commit INTEGER NOT NULL
        );
        CREATE TABLE replica_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            applied_commit INTEGER NOT NULL DEFAULT 0,
            applied_seq INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
        INSERT INTO replica_state VALUES (1, 1, 4, '2026-01-01T00:00:00+00:00');
        INSERT INTO apply_log (commit_no, waybill_no, op, status, consignee)
            VALUES (1, 'WB1', 'upsert', '已揽收', NULL),
                   (1, 'WB2', 'upsert', '运输中', NULL);
        """
    )
    raw.commit()
    raw.close()

    conn = connect(db_path)
    init_replica(conn)
    rows = conn.execute(
        "SELECT commit_no, row_seq, waybill_no FROM apply_log ORDER BY seq"
    ).fetchall()
    assert [(r["commit_no"], r["row_seq"], r["waybill_no"]) for r in rows] == [
        (1, 1, "WB1"),
        (1, 2, "WB2"),
    ]
    position = core.replica_position(conn)
    assert position["last_failed_commit"] is None
    conn.close()
