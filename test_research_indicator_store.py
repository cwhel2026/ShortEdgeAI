from research_indicator_store import load_frame, merge_loaded, save_frame


def test_save_load_roundtrip(tmp_path):
    from storage import connect

    db = connect(str(tmp_path / "paper.sqlite"))
    values = {("rsi", 60): 28.5, ("_bar_end", 60): 120.0, ("return_pct", 60): 0.2}
    save_frame(db, "BINANCE:BTCUSDT", 60, 120.0, values)
    loaded = load_frame(db, "BINANCE:BTCUSDT", 60)
    assert loaded[("rsi", 60)] == 28.5
    merged = merge_loaded({}, loaded)
    assert ("rsi", 60) in merged
    db.close()