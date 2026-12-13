from telegram_bot import BUTTONS, LIVE_KEYBOARD, LIVE_LABELS, command, live_picker_rows

def test_all_workspace_buttons_have_a_route():
    from telegram_bot import KEYBOARD, SECTION_MENUS, LABELS
    keyboards=[KEYBOARD,LIVE_KEYBOARD]+[screen[1] for screen in SECTION_MENUS.values()]
    for keyboard in keyboards:
        assert len(keyboard['keyboard'])<=6
        for row in keyboard['keyboard']:
            for button in row:
                assert button['text'] in LABELS or button['text'] in LIVE_LABELS or button['text'] in SECTION_MENUS
    assert KEYBOARD["keyboard"][0][0]["text"]=="🤖 Edge AI assistant"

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


from telegram_bot import live_picker_view, live_dashboard

def test_inline_picker_is_paginated_and_uses_explicit_selection_actions():
    rows = [{"id": str(i), "rank": i+1, "name": "Strategy "+str(i), "metrics": {"closed": i}} for i in range(14)]
    text, markup, page = live_picker_view(rows, {"0"}, "abc123")
    assert page == 0
    assert "1 selected" in text
    assert "Page 1/3" in text
    assert markup["inline_keyboard"][0][0]["callback_data"] == "lp:abc123:remove:0"
    assert markup["inline_keyboard"][1][0]["callback_data"] == "lp:abc123:add:1"
    assert all(len(b["callback_data"].encode()) <= 64 for row in markup["inline_keyboard"] for b in row)
    text, markup, page = live_picker_view(rows, {"0"}, "abc123", 99)
    assert page == 2
    assert "Page 3/3" in text
    assert "Strategy 12" in text
    assert "Strategy 0" not in text

def test_dashboard_does_not_claim_live_execution_when_disabled():
    text = live_dashboard({"credentials_saved": True, "exchange_verified": False, "execution_enabled": False}, {"strategies": [{"strategy_id": "a"}], "paused": True})
    assert "Strategy assignments: 1" in text
    assert "New entries paused: Yes" in text
    assert "Effective live flag: Off" in text
    assert "Worker route: Not armed" in text


def test_poll_lock_key_is_token_specific_stable_signed_bigint():
    from telegram_bot import polling_lock_key
    key=polling_lock_key("test-token")
    assert key==polling_lock_key("test-token")
    assert key!=polling_lock_key("other-token")
    assert -(2**63)<=key<2**63
