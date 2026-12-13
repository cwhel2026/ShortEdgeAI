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

def test_identical_indicator_checkpoint_does_not_rewrite(tmp_path):
    from storage import connect
    from research_indicator_store import save_frame,save_frames,load_frame
    db=connect(tmp_path/"checkpoint.sqlite")
    try:
        values={("rsi",60):30.}
        save_frame(db,"BINANCE:BTCUSDT",60,120,values,now=1000)
        count=db.total_changes
        save_frame(db,"BINANCE:BTCUSDT",60,120,values,now=1001)
        save_frames(db,{("BINANCE:BTCUSDT",60):(120,values)})
        assert db.total_changes==count
        save_frames(db,{("BINANCE:BTCUSDT",60):(120,{("rsi",60):31.})})
        assert load_frame(db,"BINANCE:BTCUSDT",60)[("rsi",60)]==31.
    finally:db.close()
