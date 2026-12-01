"""
Blocking and reporting (blocks.py), like WhatsApp: a blocked person's messages, calls and typing
never reach you, not even after you unblock; you can't write to someone you blocked; reports keep
the chat's last messages for review.
"""

import json

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete, or_

from auth import create_access_token
from database import async_session_factory, init_db
from models import AbuseReport, Message, User, UserBlock

ALICE = "+919600000001"
BOB = "+919600000002"   # Alice blocks Bob
CARA = "+919600000003"
PEOPLE = [ALICE, BOB, CARA]


@pytest.fixture(scope="module")
def client():
    from main import app
    with TestClient(app) as c:
        yield c


def _reset(client):
    async def run():
        await init_db()
        async with async_session_factory() as db:
            await db.execute(delete(Message).where(or_(Message.sender_id.in_(PEOPLE), Message.receiver_id.in_(PEOPLE))))
            await db.execute(delete(UserBlock).where(UserBlock.blocker_id.in_(PEOPLE)))
            await db.execute(delete(AbuseReport).where(AbuseReport.reporter_id.in_(PEOPLE)))
            for uid in PEOPLE:
                await db.merge(User(id=uid, phone_number=uid, username=f"User {uid[-1]}"))
            await db.commit()
    client.portal.call(run)


def _token(client, phone):
    async def tv():
        async with async_session_factory() as db:
            return (await db.get(User, phone)).token_version or 0
    return create_access_token(phone, phone, client.portal.call(tv))


def _h(token):
    return {"Authorization": f"Bearer {token}"}


def _send(client, token, to, text):
    return client.post("/api/messages/send", headers=_h(token), json={"receiver_id": to, "content": text})


def _history(client, token, other):
    return [m["content"] for m in client.get(f"/api/messages/{other}", headers=_h(token)).json()]


def _chats(client, token):
    page = client.get("/api/sync/conversations", headers=_h(token)).json()
    return {c["id"]: c for c in page["created"] + page["updated"]}


def _block(client, token, who, blocked=True):
    return client.put(f"/api/blocks/{who}", headers=_h(token), json={"blocked": blocked})


def _next(ws, wanted):
    for _ in range(30):
        frame = json.loads(ws.receive_text())
        if frame.get("type") == wanted:
            return frame
    raise AssertionError(f"no {wanted}")


def test_block_unblock_and_the_list(client):
    _reset(client)
    a = _token(client, ALICE)
    assert client.get("/api/blocks", headers=_h(a)).json() == {"blocked": []}

    assert _block(client, a, BOB).json() == {"user_id": BOB, "blocked": True}
    assert _block(client, a, BOB).status_code == 200  # twice is fine
    listed = client.get("/api/blocks", headers=_h(a)).json()["blocked"]
    assert [p["user_id"] for p in listed] == [BOB]
    assert listed[0]["name"] == "User 2"

    _block(client, a, BOB, blocked=False)
    assert client.get("/api/blocks", headers=_h(a)).json() == {"blocked": []}

    # Not yourself, not someone who isn't on Flick, not without signing in
    assert _block(client, a, ALICE).status_code == 404
    assert _block(client, a, "+910000000000").status_code == 404
    assert client.put(f"/api/blocks/{BOB}", json={"blocked": True}).status_code == 401


def test_a_blocked_person_s_messages_never_reach_you_not_even_after_unblocking(client):
    _reset(client)
    a, b = _token(client, ALICE), _token(client, BOB)
    before = _send(client, b, ALICE, "before the block").json()["message_id"]
    # (it reached Alice's phone before the block, so it isn't waiting to be delivered)
    client.post("/api/messages/delivered", headers=_h(a), json={"message_ids": [before]})
    _block(client, a, BOB)

    with client.websocket_connect(f"/ws/{ALICE}?token={a}") as wa:
        r = _send(client, b, ALICE, "are you there?")
        assert r.status_code == 200  # Bob isn't told: his message just stays at one tick
        mid = r.json()["message_id"]
        # Alice's phone gets nothing live: the next frame she sees is her own pong
        wa.send_text(json.dumps({"type": "ping"}))
        frame = json.loads(wa.receive_text())
        while frame.get("type") not in ("pong", "chat_message"):
            frame = json.loads(wa.receive_text())
        assert frame["type"] == "pong"

    # Bob still sees it (one tick); Alice doesn't, nor in her chat list preview / unread count
    assert "are you there?" in _history(client, b, ALICE)
    assert _history(client, a, BOB) == ["before the block"]
    chat = _chats(client, a)[BOB]
    assert chat["last_message"] == "before the block"
    assert chat["unread"] == 1

    # A push "delivered" or opening the chat gives Bob no ticks for it
    client.post("/api/messages/delivered", headers=_h(a), json={"message_ids": [mid]})
    with client.websocket_connect(f"/ws/{ALICE}?token={a}") as wa:
        wa.send_text(json.dumps({"type": "mark_read", "data": {"sender_id": BOB}}))
        wa.send_text(json.dumps({"type": "ping"}))
        _next(wa, "pong")

    async def status():
        async with async_session_factory() as db:
            m = await db.get(Message, mid)
            return str(m.status.value if hasattr(m.status, "value") else m.status)
    assert client.portal.call(status) == "SENT"

    # After unblocking, what Bob sent meanwhile still doesn't arrive, also not on reconnect
    _block(client, a, BOB, blocked=False)
    with client.websocket_connect(f"/ws/{ALICE}?token={a}") as wa:
        wa.send_text(json.dumps({"type": "ping"}))
        frame = json.loads(wa.receive_text())
        while frame.get("type") not in ("pong", "chat_message"):
            frame = json.loads(wa.receive_text())
        assert frame["type"] == "pong"
    assert "are you there?" not in _history(client, a, BOB)

    # New messages arrive again
    _send(client, b, ALICE, "hello again")
    assert _history(client, a, BOB)[-1] == "hello again"


def test_a_blocked_stranger_doesn_t_show_up_in_your_chats(client):
    _reset(client)
    a, b = _token(client, ALICE), _token(client, BOB)
    _block(client, a, BOB)
    _send(client, b, ALICE, "hi, remember me?")
    assert BOB not in _chats(client, a)


def test_you_can_t_message_or_call_someone_you_blocked(client):
    _reset(client)
    a = _token(client, ALICE)
    _block(client, a, BOB)
    r = _send(client, a, BOB, "hi")
    assert r.status_code == 403
    assert "Unblock" in r.json()["detail"]

    call = client.post("/api/call/offer", headers=_h(a), json={"call_id": "call_blocktest_1", "receiver_id": BOB, "video": False})
    assert call.status_code == 403
    assert "Unblock" in call.json()["detail"]


def test_a_blocked_person_can_t_ring_you(client):
    _reset(client)
    a, b = _token(client, ALICE), _token(client, BOB)
    _send(client, a, BOB, "call me")  # so Bob would normally be allowed to call Alice
    _block(client, a, BOB)
    call = client.post("/api/call/offer", headers=_h(b), json={"call_id": "call_blocktest_2", "receiver_id": ALICE, "video": False})
    assert call.status_code == 403
    assert "Unblock" not in call.json()["detail"]  # Bob isn't told he's blocked


def test_typing_doesn_t_reach_someone_who_blocked_you(client):
    _reset(client)
    a, b, c = _token(client, ALICE), _token(client, BOB), _token(client, CARA)
    _block(client, a, BOB)
    with client.websocket_connect(f"/ws/{ALICE}?token={a}") as wa:
        with client.websocket_connect(f"/ws/{BOB}?token={b}") as wb, client.websocket_connect(f"/ws/{CARA}?token={c}") as wc:
            wb.send_text(json.dumps({"type": "typing_start", "data": {"receiver_id": ALICE}}))
            wc.send_text(json.dumps({"type": "typing_start", "data": {"receiver_id": ALICE}}))
            typing = _next(wa, "typing_start")["data"]
            assert typing["sender_id"] == CARA  # Cara's typing shows; Bob's never came


def test_my_other_devices_hear_about_a_block(client):
    _reset(client)
    a = _token(client, ALICE)
    with client.websocket_connect(f"/ws/{ALICE}?token={a}") as wa:
        _block(client, a, BOB)
        assert _next(wa, "block_changed")["data"] == {"user_id": BOB, "blocked": True}


def test_report_keeps_the_last_messages_and_can_block_too(client, monkeypatch):
    _reset(client)
    a, b = _token(client, ALICE), _token(client, BOB)
    for i in range(12):
        _send(client, b, ALICE, f"spam {i}")
    r = client.post("/api/reports", headers=_h(a), json={"user_id": BOB, "reason": "spam", "details": "keeps sending links", "block": True})
    assert r.status_code == 200 and r.json()["blocked"] is True
    assert [p["user_id"] for p in client.get("/api/blocks", headers=_h(a)).json()["blocked"]] == [BOB]

    # Reviewed with the admin key only
    assert client.get("/api/admin/reports").status_code in (403, 404)
    import core
    monkeypatch.setattr(core, "ADMIN_API_KEY", "test-admin")
    reports = client.get("/api/admin/reports", headers={"X-Admin-Key": "test-admin"}).json()["reports"]
    mine = [x for x in reports if x["reporter_id"] == ALICE]
    assert len(mine) == 1
    report = mine[0]
    assert report["reported_user_id"] == BOB and report["reason"] == "spam" and report["details"] == "keeps sending links"
    assert [m["content"] for m in report["evidence"]] == [f"spam {i}" for i in range(2, 12)]  # the last 10

    done = client.post(f"/api/admin/reports/{report['id']}/reviewed", headers={"X-Admin-Key": "test-admin"})
    assert done.json()["status"] == "reviewed"
    still_open = client.get("/api/admin/reports", headers={"X-Admin-Key": "test-admin"}).json()["reports"]
    assert report["id"] not in [x["id"] for x in still_open]


def test_report_without_blocking_and_unknown_reasons(client):
    _reset(client)
    a = _token(client, ALICE)
    r = client.post("/api/reports", headers=_h(a), json={"user_id": BOB, "reason": "something odd"})
    assert r.status_code == 200 and r.json()["blocked"] is False
    assert client.get("/api/blocks", headers=_h(a)).json() == {"blocked": []}
    assert client.post("/api/reports", headers=_h(a), json={"group_id": "grp_not_mine"}).status_code == 404
