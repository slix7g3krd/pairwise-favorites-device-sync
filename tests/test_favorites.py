import pytest
import fullstack.favorites as mod

CASES = [
    ("fav_push_change", (1,)),
    ("fav_content_id", (1,)),
    ("fav_idempotent", (1,)),
    ("fav_cancel_broadcast", (1,)),
    ("fav_limit_hint", (1,)),
    ("fav_reconcile", (1,)),
    ("load_favorites", (1,)),
    ("build_favorites", (1,)),
    ("render_favorites", (1,)),
    ("validate_favorites", (1,)),
    ("metrics_favorites", (1,)),
    ("audit_favorites", (1,)),
    ("fallback_favorites", (1,)),
    ("determinism_favorites", (1,)),
    ("replay_favorites", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
