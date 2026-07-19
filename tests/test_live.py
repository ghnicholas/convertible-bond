"""对集思录线上接口的集成测试（需要有效账号）。"""

from __future__ import annotations

import os

import pytest

from jisilu_cb import JisiluCBClient


def _creds():
    return os.getenv("JISILU_USERNAME"), os.getenv("JISILU_PASSWORD")


@pytest.fixture(scope="module")
def client():
    user, pwd = _creds()
    if not user or not pwd:
        pytest.skip("未设置 JISILU_USERNAME / JISILU_PASSWORD")
    return JisiluCBClient(username=user, password=pwd)


def test_login(client):
    info = client.userinfo()
    assert info.get("user_id")


def test_list_full(client):
    rows = client.list(full=True)
    assert len(rows) > 100
    assert "bond_id" in rows[0] and "bond_nm" in rows[0]
    assert "convert_price" in rows[0] and "premium_rt" in rows[0]


def test_redeem_adjust_put(client):
    assert len(client.redeem()) > 50
    adj = client.adjust()
    assert isinstance(adj, dict) and len(adj["rows"]) > 50
    assert len(client.put()) > 50
    counting = client.redeem_counting()
    assert isinstance(counting, list)
    for row in counting:
        assert row["redeem_counted"] >= 1
        assert row.get("redeem_icon") not in {"R", "O"}
    adj_counting = client.adjust_counting()
    assert isinstance(adj_counting, list)
    for row in adj_counting:
        assert row["adjust_counted"] >= 1
        assert row["adjust_phase"] in {"下修计数中", "已满足下修条件"}


def test_pre_and_announcements(client):
    assert len(client.pre(history=False)) > 10
    anns = client.announcements(title="赎回")
    assert len(anns) >= 1


def test_index(client):
    q = client.index_quote()
    assert "cur_index" in q
    hist = client.index_history(as_dataframe=True)
    assert len(hist) > 100


def test_detail(client):
    bond_id = client.bonds()[0]["bond_id"]
    detail = client.detail(bond_id, with_hist=False, with_quote=True)
    assert detail["page"]["basic"].get("bond_id") == bond_id
    assert detail.get("list_row") is None or detail["list_row"]["bond_id"] == bond_id


def test_concepts(client):
    names = client.search_concepts("光伏")
    assert "光伏" in names or len(names) >= 1
    bonds = client.concept_bonds(names[0])
    assert len(bonds) >= 1


def test_price_premium_chart(client, tmp_path):
    series = client.price_premium_series("110092")
    assert series["count"] > 10
    assert len(series["dates"]) == len(series["price"]) == len(series["premium_rt"])
    out = tmp_path / "110092.png"
    path = client.plot_price_premium("110092", output=str(out), start="2024-01-01")
    assert path.exists() and path.stat().st_size > 1000
