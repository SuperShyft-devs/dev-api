"""Engagement list filters and counts, and schedules shared between engagements."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest
from sqlalchemy import text

from modules.checklists.models import (
    ChecklistTemplate,
    ChecklistTemplateItem,
    EngagementChecklist,
    EngagementChecklistTask,
)
from modules.checklists.repository import ChecklistsRepository
from modules.checklists.service import ChecklistsService
from modules.engagements.models import Engagement, EngagementSlotInfo
from modules.engagements.schemas import SlotDetail
from modules.organizations.models import Organization
from tests.helpers.auth import employee_auth_header, seed_employee

EMPLOYEE_ID = 4300
CITY = "Listville"
NOW = datetime(2027, 1, 1, tzinfo=timezone.utc)


def _cabins(key: str) -> dict:
    return {
        "is_enable": True,
        "2027-03-10": {
            "is_enable": True,
            "cabins": [
                {
                    "cabin_name": key.title(),
                    "cabin_key": key,
                    "start_time": "09:00",
                    "end_time": "12:00",
                    "slot_duration": 30,
                    "capacity_per_slot": 2,
                    "breaks": [],
                    "is_active": True,
                    **({"expert_type": "doctor"} if key.startswith("consult") else {}),
                }
            ],
        },
    }


async def _type_id(db, code: str) -> int:
    await db.execute(
        text(
            "INSERT INTO engagement_types (code, display_name, is_active) VALUES (:c, :c, true) "
            "ON CONFLICT (code) DO UPDATE SET is_active = true"
        ),
        {"c": code},
    )
    await db.commit()
    return int((await db.execute(text("SELECT id FROM engagement_types WHERE code = :c"), {"c": code})).scalar_one())


async def _org(db, organization_id: int, name: str) -> None:
    db.add(Organization(organization_id=organization_id, name=name, organization_type="corporate", status="active"))
    await db.commit()


async def _engagement(db, engagement_id: int, **values) -> Engagement:
    row = Engagement(
        **{
            "engagement_id": engagement_id,
            "engagement_name": f"Camp {engagement_id}",
            "engagement_code": f"LST{engagement_id}",
            "city": CITY,
            "status": "scheduled",
            "start_date": date(2027, 3, 10),
            "end_date": date(2027, 3, 11),
            **values,
        }
    )
    db.add(row)
    await db.commit()
    return row


@pytest.fixture
async def admin(test_db_session):
    await seed_employee(test_db_session, employee_id=EMPLOYEE_ID)
    return employee_auth_header(EMPLOYEE_ID)


@pytest.fixture
async def rows(test_db_session, admin):
    db = test_db_session
    type_id = await _type_id(db, "blood_test")
    await _org(db, 4301, "Zebra Listing Works")
    await _org(db, 4302, "apple Listing Works")
    await _engagement(db, 4311, organization_id=4301, engagement_type=type_id)
    await _engagement(
        db, 4312, organization_id=4302, engagement_type=type_id, status="running",
        start_date=date(2027, 3, 1), end_date=date(2027, 3, 31),
    )
    await _engagement(
        db, 4313, organization_id=4302, engagement_type=type_id, status="completed",
        start_date=date(2027, 1, 5), end_date=date(2027, 1, 6),
    )


async def _list(client, headers, **params) -> tuple[list[int], dict, list[dict]]:
    res = await client.get("/engagements", headers=headers, params={"city": CITY, "limit": 50, **params})
    assert res.status_code == 200, res.text
    body = res.json()
    return [r["engagement_id"] for r in body["data"]], body["meta"], body["data"]


@pytest.mark.asyncio
async def test_status_counts_ignore_the_status_filter_but_keep_the_others(async_client, admin, rows):
    ids, meta, _ = await _list(async_client, admin, status="running")
    assert ids == [4312]
    assert meta["total"] == 1
    assert meta["status_counts"] == {"scheduled": 1, "running": 1, "completed": 1}

    _, meta, _ = await _list(async_client, admin, org_id=4302)
    assert meta["status_counts"] == {"running": 1, "completed": 1}


@pytest.mark.asyncio
async def test_date_range_keeps_engagements_that_overlap_it(async_client, admin, rows):
    # 4312 started before the range and ends after it.
    ids, meta, _ = await _list(async_client, admin, date_from="2027-03-11", date_to="2027-03-20")
    assert sorted(ids) == [4311, 4312]
    assert meta["total"] == 2
    assert meta["status_counts"] == {"scheduled": 1, "running": 1}

    ids, _, _ = await _list(async_client, admin, date_to="2027-02-01")
    assert ids == [4313]


@pytest.mark.asyncio
async def test_search_and_sort_by_company_name(async_client, admin, rows):
    ids, meta, data = await _list(async_client, admin, search="zebra listing")
    assert ids == [4311]
    assert meta["total"] == 1
    assert data[0]["organization_name"] == "Zebra Listing Works"

    ids, _, _ = await _list(async_client, admin, sort_by="organization_name", sort_dir="asc")
    assert ids[-1] == 4311  # "apple" before "Zebra", whatever the case


@pytest.mark.asyncio
async def test_readiness_is_batched_and_matches_the_single_lookup(test_db_session, rows):
    db = test_db_session
    template = ChecklistTemplate(name="Listing checklist", status="active", created_at=NOW)
    db.add(template)
    await db.flush()
    items = [
        ChecklistTemplateItem(template_id=template.template_id, title=f"Item {i}", display_order=i)
        for i in range(3)
    ]
    checklist = EngagementChecklist(engagement_id=4311, template_id=template.template_id, created_at=NOW)
    db.add_all([*items, checklist])
    await db.flush()
    db.add_all(
        EngagementChecklistTask(checklist_id=checklist.checklist_id, item_id=item.item_id, status=status)
        for item, status in zip(items, ("done", "pending", "pending"))
    )
    await db.commit()
    repo = ChecklistsRepository()
    service = ChecklistsService(repo)
    batched = await service.get_engagements_readiness(db, [4311, 4312])
    assert (batched[4311].done, batched[4311].total, batched[4312].total) == (1, 3, 0)
    for engagement_id in (4311, 4312):
        assert batched[engagement_id] == await service.get_engagement_readiness(db, engagement_id)

    # The shared cleanup fixture does not know about templates.
    await db.execute(text("DELETE FROM engagement_checklists WHERE engagement_id = 4311"))
    await db.execute(text("DELETE FROM checklist_templates WHERE name = 'Listing checklist'"))
    await db.commit()


@pytest.mark.asyncio
async def test_form_bootstrap_returns_more_than_100_companies(async_client, test_db_session, admin):
    db = test_db_session
    db.add_all(
        Organization(organization_id=45000 + i, name=f"Bulk {i:03}", organization_type="corporate", status="active")
        for i in range(120)
    )
    await db.commit()
    res = await async_client.get("/engagements/form-bootstrap", headers=admin)
    assert res.status_code == 200, res.text
    ids = {o["organization_id"] for o in res.json()["data"]["organizations"]}
    assert {45000 + i for i in range(120)} <= ids


async def _shared_pair(db, *, second: dict | None = None) -> int:
    """Two camps on the same company, city and dates that share one schedule."""
    type_id = await _type_id(db, "blood_test_with_consultation")
    await _org(db, 4303, "Shared Schedule Co")
    shared = EngagementSlotInfo(slot_detail={"blood_collection": _cabins("blood"), "consultation": _cabins("consult")})
    db.add(shared)
    await db.commit()
    shared_id = int(shared.slot_detail_id)
    common = {
        "organization_id": 4303,
        "engagement_type": type_id,
        "slot_detail_id": shared_id,
        "blood_collection_type": "camp_collection",
        "consultation_mode": "offline",
        "slot_duration": 30,
    }
    await _engagement(db, 4321, **common)
    await _engagement(db, 4322, **{**common, **(second or {})})
    return shared_id


async def _persist(db, engagement_id: int, shared_id: int, slot_detail: dict) -> int | None:
    from modules.engagements.dependencies import get_engagements_service

    slot_detail_id = await get_engagements_service()._persist_slot_detail(
        db,
        slot_detail=SlotDetail.model_validate(slot_detail),
        organization_id=4303,
        city=CITY,
        start_date=date(2027, 3, 10),
        end_date=date(2027, 3, 11),
        exclude_engagement_id=engagement_id,
        existing_slot_detail_id=shared_id,
    )
    await db.commit()
    return slot_detail_id


async def _stored(db, slot_detail_id: int) -> dict:
    db.expire_all()
    return (await db.get(EngagementSlotInfo, slot_detail_id)).slot_detail


@pytest.mark.asyncio
async def test_dropping_a_section_leaves_the_other_engagement_its_schedule(test_db_session, admin):
    shared_id = await _shared_pair(test_db_session)
    new_id = await _persist(test_db_session, 4321, shared_id, {"consultation": _cabins("consult")})

    assert new_id not in (None, shared_id)
    assert not (await _stored(test_db_session, new_id)).get("blood_collection")
    assert (await _stored(test_db_session, shared_id)).get("blood_collection")


@pytest.mark.asyncio
async def test_editing_cabins_still_updates_the_shared_schedule(test_db_session, admin):
    shared_id = await _shared_pair(test_db_session)
    edited = {"blood_collection": _cabins("bloodroom"), "consultation": _cabins("consult")}
    assert await _persist(test_db_session, 4321, shared_id, edited) == shared_id
    assert "bloodroom" in str(await _stored(test_db_session, shared_id))


@pytest.mark.asyncio
async def test_dropping_a_section_updates_in_place_when_nobody_shares_it(test_db_session, admin):
    shared_id = await _shared_pair(test_db_session, second={"slot_detail_id": None})
    assert await _persist(test_db_session, 4321, shared_id, {"consultation": _cabins("consult")}) == shared_id
    assert not (await _stored(test_db_session, shared_id)).get("blood_collection")


async def _overlaps(client, headers, engagement_id: int) -> list[tuple[int, bool]]:
    res = await client.get(f"/engagements/by-code/LST{engagement_id}", headers=headers)
    assert res.status_code == 200, res.text
    return [(o["engagement_id"], o["linked"]) for o in res.json()["data"]["schedule_overlaps"]]


@pytest.mark.asyncio
async def test_detail_lists_engagements_whose_schedule_a_save_would_change(async_client, test_db_session, admin):
    await _shared_pair(test_db_session)
    common = {"organization_id": 4303, "blood_collection_type": "camp_collection"}
    await _engagement(test_db_session, 4323, **common)  # same company, city and dates; no camp days yet
    await _engagement(test_db_session, 4324, **common, start_date=date(2027, 3, 9))  # other dates

    assert await _overlaps(async_client, admin, 4321) == [(4322, True)]
    assert await _overlaps(async_client, admin, 4323) == [(4321, False), (4322, False)]
    assert await _overlaps(async_client, admin, 4324) == []


@pytest.mark.asyncio
async def test_moving_to_new_dates_leaves_the_other_engagement_its_camp_days(test_db_session, admin):
    from modules.engagements.dependencies import get_engagements_service

    shared_id = await _shared_pair(test_db_session)
    moved = {"blood_collection": _cabins("movedroom"), "consultation": _cabins("consult")}
    new_id = await get_engagements_service()._persist_slot_detail(
        test_db_session,
        slot_detail=SlotDetail.model_validate(moved),
        organization_id=4303,
        city=CITY,
        start_date=date(2027, 4, 10),
        end_date=date(2027, 4, 11),
        exclude_engagement_id=4321,
        existing_slot_detail_id=shared_id,
    )
    await test_db_session.commit()

    assert new_id not in (None, shared_id)
    assert "movedroom" not in str(await _stored(test_db_session, shared_id))
