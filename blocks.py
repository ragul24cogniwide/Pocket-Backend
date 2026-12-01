"""
Blocking people and reporting abuse (Google Play requires both for apps where people talk to each
other).

Block (like WhatsApp), PUT /api/blocks/{user_id}  {"blocked": true | false}, GET /api/blocks:
- the blocked person's messages are stored for them only (one tick on their side) and never reach
  the blocker, not even after an unblock (messaging.send_direct_message, hidden_for_receiver);
- their calls and typing don't reach the blocker (call_routes, gateway);
- the blocker can't message or call them until they unblock (BLOCKED_BY_ME);
- groups they share aren't affected;
- the blocker's other devices (phone / Flick Web) get a live `block_changed` frame.

Report, POST /api/reports {user_id | group_id, reason, details?, block?}: the chat's last messages
are copied into the report, so they can be reviewed even if they're deleted later. `block: true`
also blocks the person (1:1). Reviewed with the admin key: GET /api/admin/reports.
"""

import json
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, desc, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from auth import get_current_user
from connection_manager import manager
from core import find_user, require_admin
from database import get_db
from identity import id_forms
from models import AbuseReport, GroupMember, GroupMessage, Message, User, UserBlock, iso_utc
from sync_service import is_group_id

router = APIRouter(tags=["blocks"])

BLOCKED_BY_ME = "You blocked this contact. Unblock them to send a message."
CALL_BLOCKED_BY_ME = "You blocked this contact. Unblock them to call."
REPORT_REASONS = ("spam", "harassment", "inappropriate", "scam", "impersonation", "other")
EVIDENCE_MESSAGES = 10


# -----------------------------------------------------------------------------
# Checks used by messaging, calls and typing
# -----------------------------------------------------------------------------
async def has_blocked(db: AsyncSession, blocker_id: Optional[str], blocked_id: Optional[str]) -> bool:
    """True if account `blocker_id` blocked account `blocked_id` (account ids, not phone numbers)."""
    if not blocker_id or not blocked_id:
        return False
    row = (
        await db.execute(
            select(UserBlock.id).where(UserBlock.blocker_id == blocker_id, UserBlock.blocked_id == blocked_id).limit(1)
        )
    ).first()
    return row is not None


async def blocked_ids(db: AsyncSession, blocker_id: str) -> set:
    rows = await db.execute(select(UserBlock.blocked_id).where(UserBlock.blocker_id == blocker_id))
    return set(rows.scalars().all())


# -----------------------------------------------------------------------------
# Block / unblock
# -----------------------------------------------------------------------------
class BlockRequest(BaseModel):
    blocked: bool = True


def _person(u: User, blocked_at=None) -> dict:
    return {
        "user_id": u.id,
        "phone_number": u.phone_number,
        "name": u.username,
        "avatar_url": u.avatar_url,
        "avatar_color": u.avatar_color,
        "blocked_at": iso_utc(blocked_at),
    }


@router.get("/api/blocks")
async def list_blocks(current_user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    rows = (
        await db.execute(
            select(UserBlock, User)
            .join(User, User.id == UserBlock.blocked_id)
            .where(UserBlock.blocker_id == current_user.id)
            .order_by(desc(UserBlock.created_at))
        )
    ).all()
    return {"blocked": [_person(u, b.created_at) for b, u in rows]}


async def set_block(db: AsyncSession, me: User, other: User, blocked: bool) -> bool:
    """Blocks or unblocks; True if anything changed. Tells my other devices."""
    existing = (
        await db.execute(
            select(UserBlock).where(UserBlock.blocker_id == me.id, UserBlock.blocked_id == other.id)
        )
    ).scalar_one_or_none()
    if blocked == (existing is not None):
        return False
    if blocked:
        db.add(UserBlock(blocker_id=me.id, blocked_id=other.id))
    else:
        await db.execute(delete(UserBlock).where(UserBlock.blocker_id == me.id, UserBlock.blocked_id == other.id))
    await db.commit()
    await manager.send_to_my_devices(
        me.id, {"type": "block_changed", "data": {"user_id": other.id, "blocked": blocked}}
    )
    return True


@router.put("/api/blocks/{user_id}")
async def put_block(
    user_id: str,
    payload: BlockRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    other = await find_user(db, (user_id or "").strip())
    if other is None or other.id == current_user.id:
        raise HTTPException(status_code=404, detail="User not found")
    await set_block(db, current_user, other, payload.blocked)
    return {"user_id": other.id, "blocked": payload.blocked}


# -----------------------------------------------------------------------------
# Report
# -----------------------------------------------------------------------------
class ReportRequest(BaseModel):
    user_id: Optional[str] = None
    group_id: Optional[str] = None
    reason: str = "other"
    details: Optional[str] = Field(default=None, max_length=1000)
    block: bool = False


def _text(content: Optional[str]) -> str:
    return (content or "")[:2000]


async def _direct_evidence(db: AsyncSession, me: User, other: User) -> list:
    """The last messages the reported person sent the reporter, as the reporter sees them."""
    mine = id_forms(me.id, me.phone_number)
    theirs = id_forms(other.id, other.phone_number)
    rows = (
        await db.execute(
            select(Message)
            .where(Message.sender_id.in_(theirs), Message.receiver_id.in_(mine))
            .order_by(desc(Message.timestamp))
            .limit(EVIDENCE_MESSAGES)
        )
    ).scalars().all()
    return [
        {"id": m.id, "from": other.id, "content": _text(m.content), "extra": m.reply_to, "at": iso_utc(m.timestamp)}
        for m in reversed(rows)
    ]


async def _group_evidence(db: AsyncSession, group_id: str) -> list:
    rows = (
        await db.execute(
            select(GroupMessage)
            .where(GroupMessage.group_id == group_id, GroupMessage.kind == "text")
            .order_by(desc(GroupMessage.timestamp))
            .limit(EVIDENCE_MESSAGES)
        )
    ).scalars().all()
    return [
        {"id": m.id, "from": m.sender_id, "content": _text(m.content), "extra": m.extra, "at": iso_utc(m.timestamp)}
        for m in reversed(rows)
    ]


@router.post("/api/reports")
async def create_report(
    payload: ReportRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    reason = (payload.reason or "other").strip().lower()
    if reason not in REPORT_REASONS:
        reason = "other"
    details = (payload.details or "").strip() or None

    if payload.group_id:
        group_id = payload.group_id.strip()
        if not is_group_id(group_id):
            raise HTTPException(status_code=404, detail="Group not found")
        member = (
            await db.execute(
                select(GroupMember.id).where(GroupMember.group_id == group_id, GroupMember.user_id == current_user.id)
            )
        ).first()
        if member is None:
            raise HTTPException(status_code=404, detail="Group not found")
        report = AbuseReport(
            reporter_id=current_user.id, group_id=group_id, reason=reason, details=details,
            evidence=json.dumps(await _group_evidence(db, group_id)),
        )
        db.add(report)
        await db.commit()
        return {"report_id": report.id, "blocked": False}

    other = await find_user(db, (payload.user_id or "").strip())
    if other is None or other.id == current_user.id:
        raise HTTPException(status_code=404, detail="User not found")
    report = AbuseReport(
        reporter_id=current_user.id, reported_user_id=other.id, reason=reason, details=details,
        evidence=json.dumps(await _direct_evidence(db, current_user, other)),
    )
    db.add(report)
    await db.commit()
    report_id = report.id
    if payload.block:
        await set_block(db, current_user, other, True)
    return {"report_id": report_id, "blocked": bool(payload.block)}


@router.get("/api/admin/reports", dependencies=[Depends(require_admin)])
async def admin_reports(status: str = "open", limit: int = 100, db: AsyncSession = Depends(get_db)):
    stmt = select(AbuseReport).order_by(desc(AbuseReport.created_at)).limit(max(1, min(int(limit), 500)))
    if status in ("open", "reviewed"):
        stmt = stmt.where(AbuseReport.status == status)
    reports = (await db.execute(stmt)).scalars().all()
    return {
        "reports": [
            {
                "id": r.id,
                "reporter_id": r.reporter_id,
                "reported_user_id": r.reported_user_id,
                "group_id": r.group_id,
                "reason": r.reason,
                "details": r.details,
                "evidence": json.loads(r.evidence) if r.evidence else [],
                "status": r.status,
                "created_at": iso_utc(r.created_at),
            }
            for r in reports
        ]
    }


@router.post("/api/admin/reports/{report_id}/reviewed", dependencies=[Depends(require_admin)])
async def admin_mark_reviewed(report_id: str, db: AsyncSession = Depends(get_db)):
    res = await db.execute(update(AbuseReport).where(AbuseReport.id == report_id).values(status="reviewed"))
    await db.commit()
    if not res.rowcount:
        raise HTTPException(status_code=404, detail="Report not found")
    return {"id": report_id, "status": "reviewed"}
