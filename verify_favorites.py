#!/usr/bin/env python3
"""收藏跨设备同步：六项修复的端到端行为自检（纯标准库，不依赖 pytest）。

用法：
    python3 verify_favorites.py

它不替换仓库自带的 tests/test_favorites.py 契约测试与
tests/test_favorites_behavior.py 回归套件，只提供一个可直接运行的
“六个按”证据总检：每个入口 f(1) 的 canonical 报告必须全绿，
canonical 回放的六项证明必须全部成立。
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import fullstack.favorites as mod  # noqa: E402

FAILURES = []


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    if not cond:
        FAILURES.append(name)
    print(f"[{status}] {name}" + (f" -- {detail}" if detail else ""))


def main():
    entries = [
        "fav_push_change", "fav_content_id", "fav_idempotent",
        "fav_cancel_broadcast", "fav_limit_hint", "fav_reconcile",
        "load_favorites", "build_favorites", "render_favorites",
        "validate_favorites", "metrics_favorites", "audit_favorites",
        "fallback_favorites", "determinism_favorites", "replay_favorites",
    ]

    # 0. 15 个入口对契约调用 f(1) 均不抛异常、返回非 None
    reports = {}
    for name in entries:
        try:
            reports[name] = getattr(mod, name)(1)
            check(f"entry {name}(1) not None", reports[name] is not None)
        except Exception as exc:  # noqa: BLE001 - 自检需要兜住并报告
            check(f"entry {name}(1) no raise", False, repr(exc))

    # 1. 六个修复场景的每条检查都必须为真，且报告可 JSON 序列化
    for name in entries[:6]:
        report = reports.get(name)
        if not isinstance(report, dict):
            check(f"{name} returns report dict", False, type(report).__name__)
            continue
        check(f"{name} ok=True", report.get("ok") is True)
        failed = [k for k, v in report.get("checks", {}).items() if not v]
        check(f"{name} all {len(report.get('checks', {}))} checks green",
              not failed, f"failed={failed}")
        try:
            json.dumps(report, ensure_ascii=False)
            json_ok = True
        except TypeError as exc:
            json_ok = False
            check(f"{name} JSON serializable", False, str(exc))
        check(f"{name} JSON serializable", json_ok)

    # 2. 端到端 canonical 回放：六项证明全部成立
    replay = reports.get("replay_favorites") or mod.replay_favorites(1)
    check("replay all_six_fixed", replay.get("all_six_fixed") is True,
          str(replay.get("proofs")))
    for proof, passed in replay.get("proofs", {}).items():
        check(f"replay proof: {proof}", passed is True)

    # 3. 生命周期证据
    metrics = reports.get("metrics_favorites") or mod.metrics_favorites(1)
    check("metrics all_requirements_met", metrics.get("all_requirements_met") is True)
    audit = reports.get("audit_favorites") or mod.audit_favorites(1)
    check("audit all stages ran", audit.get("all_stages_ran") is True)
    check("audit seq monotonic", audit.get("seq_monotonic") is True)
    fallback = reports.get("fallback_favorites") or mod.fallback_favorites(1)
    check("fallback all safe & structured",
          fallback.get("all_safe") is True and fallback.get("all_errors_structured") is True)
    det = reports.get("determinism_favorites") or mod.determinism_favorites(1)
    check("determinism reproducible", det.get("deterministic") is True)
    check("determinism seed sensitive", det.get("seed_sensitive") is True)
    val = reports.get("validate_favorites") or mod.validate_favorites(1)
    check("validate good/bad/config",
          val.get("all_checks_pass") is True and val.get("bad_config_rejected") is True)

    # 4. 关键机制的直接抽查（与行为测试同源的最小断言）
    app = mod.build_favorites({"max_favorites": 3})
    phone = app.add_device("phone")
    tablet = app.add_device("tablet")
    art = {"content_id": "verify-1", "title": "验证文章", "url": "https://e.com/v1"}
    phone.favorite(art, idempotency_key="verify-key-1")
    check("push: tablet sees new favorite immediately",
          tablet.has_content(mod.content_key(art)) is True)

    # 填满 3 篇上限，第 4 篇必须被显式拒绝
    for i in range(2, 4):
        phone.favorite({"content_id": f"verify-{i}", "title": f"填充 {i}",
                        "url": f"https://e.com/v{i}"},
                       idempotency_key=f"verify-fill-{i}")
    check("limit: seeded exactly at cap", app.server.active_count() == 3,
          f"count={app.server.active_count()}")
    over = phone.favorite(
        {"content_id": "verify-over", "title": "超限篇", "url": "https://e.com/over"},
        idempotency_key="verify-over-key")
    check("limit: explicit code/hint at cap",
          over.get("code") == mod.CODE_LIMIT_EXCEEDED and bool(over.get("hint")),
          str(over.get("code")))
    check("limit: server still at cap and no over record",
          app.server.active_count() == 3
          and app.server.get_by_content(mod.content_key({"content_id": "verify-over"})) is None)

    print()
    if FAILURES:
        print(f"VERIFY FAILED: {len(FAILURES)} -> {FAILURES}")
        return 1
    print("VERIFY ALL PASS: 六类事故的六个修复方针均有可执行证据")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
