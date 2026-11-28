from apps.data_capture import rail_points as rp


def test_luvalave_set_unchanged():
    assert rp.excluded_rails("luvalave") == frozenset({"R04", "R08", "MIX", "CLR"})


def test_bena_road_excludes_mixed_and_clearance_only():
    ex = rp.excluded_rails("bena_road")
    assert ex == frozenset({"R25", "R26", "SCLR"})
    assert "R04" not in ex and "R08" not in ex


def test_unlisted_branch_excludes_nothing():
    assert rp.excluded_rails("waigani") == frozenset()
