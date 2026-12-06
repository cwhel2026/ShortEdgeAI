from storage import connect
from research_indicator_store import ensure_schema, save_frames, load_frame
from features import Features

def test_batch_snapshot_monotonic(tmp_path):
    db=connect(str(tmp_path/"indicator.sqlite"))
    ensure_schema(db)
    save_frames(db,{("A",60):(120,{("rsi",60):42}),("B",60):(180,{("rsi",60):55})})
    save_frames(db,{("A",60):(60,{("rsi",60):99})})
    assert load_frame(db,"A",60)=={("rsi",60):42}
    assert load_frame(db,"B",60)=={("rsi",60):55}
    db.close()

def test_buffer_flush(tmp_path):
    db=connect(str(tmp_path/"buffer.sqlite"))
    ensure_schema(db)
    f=Features()
    f.indicator_db=db
    f.buffer_indicators=True
    f.values["A"]={("_bar_end",60):120,("rsi",60):40}
    f.persist_frame("A",60)
    f.values["A"]={("_bar_end",60):180,("rsi",60):50}
    f.persist_frame("A",60)
    assert load_frame(db,"A",60) is None
    f.flush_indicators()
    assert load_frame(db,"A",60)[("rsi",60)]==50
    assert not f.pending_indicator_frames
    db.close()
