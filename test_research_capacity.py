from research_capacity import ResearchCapacityManager, max_active_forward


def test_capacity_promotion_respects_limit(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    from storage import connect

    db = connect(path)
    mgr = ResearchCapacityManager(db, limit=2)
    assert mgr.promote("a")
    assert mgr.promote("b")
    assert not mgr.promote("c")
    assert mgr.state_of("c")[0] == "awaiting_capacity"
    assert mgr.evaluable("a")
    assert not mgr.evaluable("c")
    db.close()


def test_sync_catalog_promotes_when_slot_opens(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    from storage import connect

    db = connect(path)
    mgr = ResearchCapacityManager(db, limit=1)
    mgr.set_state("x", "active_forward_test", "test")
    mgr.set_state("y", "awaiting_capacity", "full")
    mgr.sync_catalog(["x", "y"])
    assert mgr.state_of("y")[0] == "awaiting_capacity"
    db.execute("DELETE FROM research_capacity_state WHERE strategy_id='x'")
    db.commit()
    mgr.sync_catalog(["y"])
    assert mgr.state_of("y")[0] == "active_forward_test"
    db.close()


def test_default_limit_is_high_enough_for_forward_scale():
    assert max_active_forward() >= 1000