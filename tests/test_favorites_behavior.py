"""收藏与跨设备同步：六个修复的行为回归测试（对应需求中的六个「按」）。

运行：python -m pytest -q
本文件不替换仓库自带的 tests/test_favorites.py 契约测试，而是把题目描述的
六类事故逐一对到真实 API 上做端到端断言。
"""

import pytest

import fullstack.favorites as m
from fullstack.favorites import (
    DEFAULT_CONFIG,
    ChangePushBus,
    DeviceClient,
    FavoritesApp,
    IdempotencyTable,
    OfflineQueue,
    FavoriteServer,
    content_key,
    dedupe_by_content,
    fallback_favorites,
    load_favorites,
    metrics_favorites,
    reconcile_lists,
    render_favorites,
    replay_favorites,
    title_dedup_key,
    validate_config,
    validate_favorites,
    validate_record,
    audit_favorites,
    build_favorites,
    determinism_favorites,
)


SIX_ENTRIES = [
    "fav_push_change",
    "fav_content_id",
    "fav_idempotent",
    "fav_cancel_broadcast",
    "fav_limit_hint",
    "fav_reconcile",
]


# --- 修复 1：同步按变更推送 -------------------------------------------------

def test_phone_favorite_appears_on_tablet_without_refresh():
    app = build_favorites()
    phone = app.add_device("phone")
    tablet = app.add_device("tablet")
    article = {"content_id": "art-push-1", "title": "手机收藏的文章",
               "url": "https://read.example.com/a/1"}

    result = phone.favorite(article, idempotency_key="push-key-1")

    assert result["ok"] is True
    # 平板没有调用任何 refresh，推送回调已把列表更新
    assert tablet.has_content(content_key(article)) is True
    view = render_favorites(tablet)
    assert view["count"] == 1
    assert view["items"][0]["content_key"] == content_key(article)
    assert len(tablet.received) == 1
    assert tablet.received[0]["type"] == "favorite_added"


def test_push_bus_counts_deliveries_and_offline_device_catches_up():
    server = FavoriteServer({"max_favorites": 50})
    phone = DeviceClient("phone", server)
    tablet = DeviceClient("tablet", server)
    late = DeviceClient("late", server, online=False, subscribe=False)

    article = {"content_id": "art-push-2", "title": "补推文章",
               "url": "https://e.com/2"}
    server.add(article, device="phone", idempotency_key="push-key-2")

    assert server.bus.published == 1
    assert server.bus.deliveries == 2  # phone + tablet
    assert len(tablet.received) == 1
    assert len(late.active_records()) == 0
    caught = late.connect()
    assert caught == 1
    assert late.has_content(content_key(article)) is True


# --- 修复 2：去重按内容标识 -------------------------------------------------

def test_same_title_distinct_articles_get_distinct_content_keys():
    a = {"content_id": "art-1001", "title": "周报：第48周", "url": "https://x/1"}
    b = {"content_id": "art-2002", "title": "周报：第48周", "url": "https://y/2"}
    assert title_dedup_key(a) == title_dedup_key(b)   # 朴素标题键会撞
    assert content_key(a) != content_key(b)           # 内容标识不撞


def test_dedupe_by_content_keeps_same_title_and_merges_same_content():
    items = [
        {"content_id": "art-1001", "title": "周报：第48周",
         "url": "https://news.example.com/p/1001", "source": "公众号"},
        {"content_id": "art-2002", "title": "周报：第48周",
         "url": "https://blog.example.com/b/2002", "source": "博客"},
        {"content_id": "art-3003", "title": "产品需求文档 v2",
         "url": "https://docs.example.com/d/3003"},
        {"content_id": "art-3003", "title": "产品需求文档（终版）",
         "url": "https://docs.example.com/d/3003?utm_source=email&spm=abc",
         "revised": True},
    ]
    result = dedupe_by_content(items)

    assert result["unique_count"] == 3
    keys = [row["content_key"] for row in result["unique"]]
    assert "content_id:art-1001" in keys
    assert "content_id:art-2002" in keys          # 同名第二篇没有被吞
    assert "content_id:art-3003" in keys
    merged_group = result["groups"]["content_id:art-3003"]
    assert len(merged_group) == 2                 # 同一内容改名/带追踪参数合并
    merged_row = next(r for r in result["unique"]
                      if r["content_key"] == "content_id:art-3003")
    assert merged_row["merged_count"] == 2
    # NFKC 归一化会把全角括号转为半角
    assert merged_row["title"] == m.normalize_title("产品需求文档（终版）")


# --- 修复 3：提交按幂等键 ---------------------------------------------------

def test_offline_queue_flush_with_idempotency_key_yields_one_record():
    app = build_favorites({"max_favorites": 50})
    phone = app.add_device("phone")
    phone.disconnect()
    article = {"content_id": "art-idem-1", "title": "离线幂等文章",
               "url": "https://e.com/i1"}
    key = "idem-key-0001"

    queued = phone.favorite(article, idempotency_key=key, ts=1)
    assert queued["queued"] is True
    assert len(phone.queue) == 1
    assert len(phone.queue.pending()) == 1

    phone.connect()
    flushed = phone.flush_queue(ts=2)
    assert len(flushed) == 1 and flushed[0]["created"] is True
    favorite_id = flushed[0]["favorite_id"]

    # 弱网重试 / 重复投递：同一幂等键再来两次
    replay_1 = app.server.add(article, device="phone", idempotency_key=key, ts=3)
    replay_2 = app.server.add(article, device="phone", idempotency_key=key, ts=4)
    assert replay_1["replayed"] is True
    assert replay_2["replayed"] is True
    assert replay_1["favorite_id"] == favorite_id
    assert replay_2["favorite_id"] == favorite_id
    assert app.server.idem.replays == 2

    content = content_key(article)
    rows = [r for r in app.server.records.values() if r["content_key"] == content]
    assert len(rows) == 1
    assert phone.queue.ops[0]["status"] == "done"
    assert len(phone.queue.pending()) == 0
    assert len(phone.active_records()) == 1  # flush 成功后的推送回灌


def test_idempotency_table_dedupes_directly():
    table = IdempotencyTable()
    response = {"ok": True, "favorite_id": "fav-1"}
    table.put("k", response)
    assert table.has("k")
    assert table.get("k") == response
    assert table.get("missing") is None
    assert len(table) == 1


def test_offline_queue_assigns_stable_keys():
    queue = OfflineQueue()
    op = queue.enqueue("favorite_add", {"title": "x"})
    assert op["idempotency_key"].startswith("idem-queue-")
    assert op["status"] == "pending"
    queue.mark(op, "done", {"ok": True})
    assert queue.pending() == []


# --- 修复 4：取消按广播 -----------------------------------------------------

def test_cancel_broadcast_removes_from_all_devices_and_detail_is_structured():
    app = build_favorites()
    phone = app.add_device("phone")
    tablet = app.add_device("tablet")
    article = {"content_id": "art-cancel-1", "title": "待取消文章",
               "url": "https://e.com/c1"}
    add = phone.favorite(article, idempotency_key="cancel-add")
    key = content_key(article)

    cancel = phone.cancel_favorite(article, idempotency_key="cancel-key")
    assert cancel["ok"] is True and cancel["cancelled"] is True

    cancel_events = [e for e in app.server.change_log
                     if e["type"] == "favorite_cancelled"]
    assert len(cancel_events) == 1
    assert cancel_events[0]["tombstone"] is True
    assert any(e["type"] == "favorite_cancelled" for e in tablet.received)
    assert tablet.has_content(key) is False

    detail = tablet.open_content(key)
    assert detail["ok"] is False
    assert detail["code"] == "favorite_not_found"

    # 离线设备重连后按变更日志补到 add + cancel 两条
    laptop = DeviceClient("laptop", app.server, online=False, subscribe=False)
    caught = laptop.connect()
    assert caught == 2
    assert laptop.open_content(key)["code"] == "favorite_not_found"

    # 取消本身幂等
    replay = app.server.cancel(article, idempotency_key="cancel-key")
    assert replay["replayed"] is True
    again = app.server.cancel(add["favorite_id"], idempotency_key="cancel-key-2")
    assert again["already_cancelled"] is True


# --- 修复 5：上限按显式提示 -------------------------------------------------

def test_over_limit_returns_explicit_hint_and_never_silent():
    app = build_favorites({"max_favorites": 3})
    phone = app.add_device("phone")
    seeds = []
    for i in range(1, 4):
        art = {"content_id": f"art-lim-{i}", "title": f"种子 {i}",
               "url": f"https://e.com/lim/{i}"}
        seeds.append(phone.favorite(art, idempotency_key=f"seed-{i}"))

    fourth = {"content_id": "art-lim-4", "title": "第四篇",
              "url": "https://e.com/lim/4"}
    rejected = phone.favorite(fourth, idempotency_key="limit-key")

    assert rejected["ok"] is False
    assert rejected["code"] == "favorite_limit_exceeded"
    assert rejected["limit"] == 3
    assert rejected["current"] == 3
    assert rejected["remaining"] == 0
    assert "3" in rejected["hint"] and rejected["user_message"]

    assert app.server.active_count() == 3
    assert app.server.get_by_content(content_key(fourth)) is None
    view = render_favorites(phone)
    assert view["count"] == 3 and view["can_add"] is False
    assert len(view["notices"]) == 1
    assert view["notices"][0]["code"] == "favorite_limit_exceeded"

    # 同一幂等键重试：仍然拿到显式拒绝，而不是偷偷成功
    replay = app.server.add(fourth, idempotency_key="limit-key")
    assert replay["ok"] is False and replay["code"] == "favorite_limit_exceeded"

    # 取消一篇腾出名额后，用新幂等键可以成功
    phone.cancel_favorite(seeds[0]["favorite_id"], idempotency_key="free-slot")
    retry = phone.favorite(fourth, idempotency_key="limit-key-new")
    assert retry["ok"] is True
    assert app.server.active_count() == 3


def test_config_rejects_non_positive_limit():
    errors = validate_config({"max_favorites": 0})
    assert any("max_favorites must be an integer >= 1" in e for e in errors)
    assert validate_config(DEFAULT_CONFIG) == []


# --- 修复 6：列表按服务端对账 -----------------------------------------------

def test_reconcile_detects_missing_ghost_and_stale_then_converges():
    app = build_favorites({"max_favorites": 50})
    phone = app.add_device("phone")
    tablet = app.add_device("tablet")
    arts = [{"content_id": f"art-rec-{i}", "title": f"对账文章 {i}",
             "url": f"https://e.com/r{i}"} for i in range(1, 5)]
    ids = [phone.favorite(a, idempotency_key=f"rec-add-{i}")["favorite_id"]
           for i, a in enumerate(arts, start=1)]
    phone.cancel_favorite(ids[3], idempotency_key="rec-cancel-4")

    k1, k2, k4 = (content_key(arts[0]), content_key(arts[1]),
                  content_key(arts[3]))
    # 人为制造漂移：缺 R2、留 R4 幽灵、R1 标题陈旧
    tablet.records = {
        ids[0]: {"favorite_id": ids[0], "content_key": k1, "title": "旧标题",
                 "status": "active", "version": 1, "seq": 1},
        ids[2]: dict(app.server.records[ids[2]]),
        ids[3]: {"favorite_id": ids[3], "content_key": k4, "title": "对账文章 4",
                 "status": "active", "version": 1, "seq": 4},
    }

    report = tablet.reconcile_with_server()
    assert report["drift"] is True
    assert report["added_keys"] == [k2]
    assert report["removed_keys"] == [k4]
    assert any(u["content_key"] == k1 for u in report["updated"])

    assert tablet.content_keys() == [content_key(a) for a in arts[:3]]
    second = tablet.reconcile_with_server()
    assert second["drift"] is False  # 对账幂等


def test_reconcile_pure_function_matches_server_truth():
    local = [
        {"content_key": "c1", "title": "一", "version": 1, "favorite_id": "f1"},
        {"content_key": "ghost", "title": "幽灵", "version": 1, "favorite_id": "fg"},
    ]
    server = [
        {"content_key": "c1", "title": "一（新）", "version": 2, "favorite_id": "f1"},
        {"content_key": "c2", "title": "二", "version": 1, "favorite_id": "f2"},
    ]
    report = reconcile_lists(local, server)
    assert report["added_keys"] == ["c2"]
    assert report["removed_keys"] == ["ghost"]
    assert report["updated"][0]["content_key"] == "c1"
    assert [r["content_key"] for r in report["merged"]] == ["c1", "c2"]


# --- 生命周期函数 -----------------------------------------------------------

def test_load_config_defaults_merge_and_json():
    assert load_favorites(None) == DEFAULT_CONFIG
    cfg = load_favorites('{"max_favorites": 5}')
    assert cfg["max_favorites"] == 5
    assert cfg["push_enabled"] is True
    assert load_favorites(1)["version"] == 1
    broken = load_favorites("{not json")
    assert broken["max_favorites"] == DEFAULT_CONFIG["max_favorites"]
    assert "config_error" in broken


def test_build_and_render_lifecycle():
    app = build_favorites({"max_favorites": 7})
    assert isinstance(app, FavoritesApp)
    device = app.add_device("phone")
    device.favorite({"content_id": "x1", "title": "X", "url": "https://e.com/x"},
                   idempotency_key="bx")
    view = render_favorites(device)
    assert view["count"] == 1 and view["limit"] == 7
    assert view["remaining"] == 6 and view["can_add"] is True
    assert render_favorites(1)["ok"] is True
    assert render_favorites({"items": [], "limit": 9})["limit"] == 9


def test_validate_record_rules():
    good = {"content_id": "art-ok", "title": "合法",
            "url": "https://example.com/ok", "version": 1, "status": "active"}
    assert validate_record(good) == []

    no_identity = {"title": "  "}
    errors = validate_record(no_identity)
    assert "content identity is required (content_id/url/content_hash)" in errors
    assert "title is required" in errors

    bad = {"content_id": "art-bad", "title": "坏记录", "url": "bad-url",
           "status": "nope", "version": 0}
    errors = validate_record(bad)
    assert "url must be an absolute http(s) URL" in errors
    assert "status must be 'active' or 'cancelled'" in errors
    assert "version must be an integer >= 1" in errors
    report = validate_favorites(1)
    assert report["ok"] is True
    assert report["valid_record_errors"] == []
    assert report["bad_config_rejected"] is True


def test_metrics_aggregation_and_canonical_requirements():
    stats = metrics_favorites([
        {"favorite_id": "f1", "content_key": "c1", "status": "active",
         "origin_device": "phone"},
        {"favorite_id": "f2", "content_key": "c1", "status": "active",
         "origin_device": "phone"},
        {"favorite_id": "f3", "content_key": "c2", "status": "cancelled",
         "origin_device": "tablet"},
    ])
    assert stats["active"] == 2
    assert stats["cancelled"] == 1
    # 两条 active 指向同一内容标识：去重后只有 1 个内容
    assert stats["distinct_content"] == 1
    assert stats["duplicate_active_rows"] == 1
    assert stats["by_device"] == {"phone": 2}

    canonical = metrics_favorites(1)
    assert canonical["all_requirements_met"] is True
    assert all(canonical["checks"].values())


def test_audit_lifecycle_and_monotonic_seq():
    assert audit_favorites(build_favorites()) == []
    events = audit_favorites([{"type": "x", "ts": 9}, {"type": "y", "ts": 10}])
    assert [e["seq"] for e in events] == [1, 2]
    assert events[0]["type"] == "x"

    report = audit_favorites(1)
    assert report["ok"] is True
    assert report["all_stages_ran"] is True
    assert report["seq_monotonic"] is True
    assert report["event_count"] >= 5


def test_fallback_is_structured_and_uses_cache():
    app = build_favorites()
    device = app.add_device("phone")
    device.favorite({"content_id": "f1", "title": "缓存文章",
                     "url": "https://e.com/f1"}, idempotency_key="fb")
    fb = fallback_favorites(device, error="push_timeout")
    assert fb["fallback"] is True
    assert fb["error"] == "push_timeout"
    assert fb["cache_count"] == 1
    assert fb["items"][0]["content_key"] == "content_id:f1"
    assert fb["all_errors_structured"] is True

    canonical = fallback_favorites(1)
    assert canonical["all_safe"] is True
    assert canonical["all_errors_structured"] is True
    assert canonical["served_from_cache"] is True


def test_determinism_is_reproducible_and_seed_sensitive():
    first = determinism_favorites(seed=42, count=6)
    second = determinism_favorites(seed=42, count=6)
    other = determinism_favorites(seed=7, count=6)
    assert first["runs_equal"] is True
    assert first["records"] == second["records"]
    assert first["fingerprint"] == second["fingerprint"]
    assert first["records"] != other["records"]
    assert first["seed_sensitive"] is True


def test_replay_custom_trace_reproduces_sync_and_audit():
    trace = [
        {"type": "device", "name": "phone"},
        {"type": "device", "name": "tablet"},
        {"type": "add", "ts": 1, "device": "phone", "key": "k1",
         "article": {"content_id": "c1", "title": "甲", "url": "https://e.com/1"}},
        {"type": "add", "ts": 2, "device": "phone", "key": "k2",
         "article": {"content_id": "c2", "title": "乙", "url": "https://e.com/2"}},
        {"type": "cancel", "ts": 3, "device": "phone", "key": "kc",
         "target": {"content_id": "c1"}},
        {"type": "reconcile", "ts": 4, "device": "tablet"},
    ]
    replay = replay_favorites(trace)
    assert replay["ok"] is True
    assert [item["content_key"] for item in replay["final"]["items"]] == [
        "content_id:c2"]
    types = [event["type"] for event in replay["audit"]]
    assert "favorite_added" in types
    assert "favorite_cancelled" in types
    assert "list_reconciled" in types
    seqs = [event["seq"] for event in replay["audit"]]
    assert seqs == list(range(1, len(seqs) + 1))


def test_canonical_replay_covers_all_six_fixes():
    replay = replay_favorites(1)
    assert replay["all_six_fixed"] is True
    assert all(replay["proofs"].values())
    assert len(replay["trace"]) == len(m.CANONICAL_TRACE)


@pytest.mark.parametrize("entry", SIX_ENTRIES)
def test_six_canonical_reports_have_all_checks_green(entry):
    report = getattr(m, entry)(1)
    assert report["ok"] is True
    assert report["principle"]
    assert report["checks"]
    failed = [name for name, passed in report["checks"].items() if not passed]
    assert failed == [], f"{entry} failed checks: {failed}"


def test_all_fifteen_contract_entries_accept_one():
    names = SIX_ENTRIES + [
        "load_favorites", "build_favorites", "render_favorites",
        "validate_favorites", "metrics_favorites", "audit_favorites",
        "fallback_favorites", "determinism_favorites", "replay_favorites",
    ]
    for name in names:
        assert getattr(m, name)(1) is not None
