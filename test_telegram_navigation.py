from telegram_bot import BUTTONS, LIVE_KEYBOARD, LIVE_LABELS, command, live_picker_rows

def test_reverse_actions_are_visible_and_route_correctly():
    labels = {label for row in BUTTONS for label in row}
    assert "🔄 Reverse strategy" in labels
    assert "🔄 Reverse leaderboard" in labels
    assert command("🔄 Reverse strategy") == "/reverse"
    assert command("🔄 Reverse leaderboard") == "/reverseleaderboard"
    assert command("Reverse ID: abcdef123456 | -4%") == "/reverse"

def test_live_bindings_view_is_visible():
    labels = {button["text"] for row in LIVE_KEYBOARD["keyboard"] for button in row}
    assert "📋 My live strategies" in labels
    assert LIVE_LABELS["📋 My live strategies"] == "/mybindings"

def test_picker_excludes_assigned_duplicates_and_ineligible_accounts():
    def row(sid, rank, **kwargs):
        return {"id": sid, "rank": rank, "account": {"initial_balance": 1000}, **kwargs}
    rows = [row("new", 3), row("assigned", 1), row("new", 2), row("paused", 1, paused=True), row("retired", 1, retirement={"reason": "test"}), {"id": "missing", "rank": 1}, row("reverse", 4, reverse_of="parent")]
    assert [r["id"] for r in live_picker_rows(rows, {"assigned"})] == ["new", "reverse"]
