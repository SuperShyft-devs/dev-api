"""Staff adding one person to a company camp from the admin."""

from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import text

from modules.engagements.models import Engagement, EngagementSlotInfo
from modules.organizations.models import Organization
from modules.users.models import User
from tests.helpers.auth import employee_auth_header, seed_employee

EMPLOYEE_ID = 4400
ORG_ID = 4401
CAMP_ID = 4411
DAY = "2027-03-10"


def _slots() -> dict:
    cabin = {
        "cabin_name": "Cabin 1", "cabin_key": "cabin_1", "start_time": "09:00", "end_time": "12:00",
        "slot_duration": 30, "capacity_per_slot": 1, "breaks": [], "is_active": True,
    }
    return {"blood_collection": {"is_enable": True, DAY: {"is_enable": True, "cabins": [cabin]}}}


def _payload(phone: str, **changes) -> dict:
    return {
        "first_name": "Asha", "last_name": "Rao", "age": 34, "phone": phone,
        "blood_collection_date": DAY, "blood_collection_time_slot": "09:30", "blood_collection_cabin": "cabin_1",
        **changes,
    }


@pytest.fixture
async def admin(test_db_session):
    await seed_employee(test_db_session, employee_id=EMPLOYEE_ID)
    return employee_auth_header(EMPLOYEE_ID)


@pytest.fixture
async def make_camp(test_db_session, admin):
    db = test_db_session
    db.add(Organization(organization_id=ORG_ID, name="Add People Ltd", organization_type="corporate", status="active"))
    slot_row = EngagementSlotInfo(
        slot_detail=_slots(),
    )
    db.add(slot_row)
    await db.commit()

    async def make(engagement_id: int = CAMP_ID, **values) -> int:
        db.add(
            Engagement(
                **{
                    "engagement_id": engagement_id, "engagement_name": "Add camp", "engagement_code": f"ADD{engagement_id}",
                    "organization_id": ORG_ID, "city": "Addville", "status": "scheduled",
                    "start_date": date(2027, 3, 10), "end_date": date(2027, 3, 11),
                    "blood_collection_type": "camp_collection", "payment_type": "paid_by_group",
                    "slot_detail_id": slot_row.slot_detail_id, **values,
                }
            )
        )
        await db.commit()
        return engagement_id

    return make


async def _people(db, engagement_id: int) -> int:
    db.expire_all()
    return int(
        (
            await db.execute(
                text("SELECT count(*) FROM engagement_participants WHERE engagement_id = :e"), {"e": engagement_id}
            )
        ).scalar_one()
    )


async def test_adds_a_new_person_with_their_slot(async_client, test_db_session, admin, make_camp):
    camp = await make_camp()
    res = await async_client.post(f"/engagements/{camp}/participants", headers=admin, json=_payload("9440000001"))
    assert res.status_code == 201, res.text
    data = res.json()["data"]
    assert data["created"] is True
    assert data["engagement_id"] == camp
    assert await _people(test_db_session, camp) == 1


async def test_existing_account_keeps_its_own_details(async_client, test_db_session, admin, make_camp):
    camp = await make_camp()
    test_db_session.add(User(user_id=4490, first_name="Original", age=50, phone="9440000002", status="active"))
    await test_db_session.commit()
    res = await async_client.post(f"/engagements/{camp}/participants", headers=admin, json=_payload("9440000002"))
    assert res.status_code == 201, res.text
    assert res.json()["data"]["user_id"] == 4490
    assert res.json()["data"]["created"] is False
    name = await test_db_session.execute(text("SELECT first_name FROM users WHERE user_id = 4490"))
    assert name.scalar_one() == "Original"


async def test_cannot_be_pointed_at_another_engagement(async_client, test_db_session, admin, make_camp):
    camp = await make_camp()
    other = await make_camp(CAMP_ID + 1)
    res = await async_client.post(
        f"/engagements/{camp}/participants",
        headers=admin,
        json=_payload("9440000003", referred_by=f"ADD{other}"),
    )
    assert res.status_code == 201, res.text
    assert await _people(test_db_session, camp) == 1
    assert await _people(test_db_session, other) == 0


async def test_same_person_twice_and_full_slot_are_refused(async_client, test_db_session, admin, make_camp):
    camp = await make_camp()
    url = f"/engagements/{camp}/participants"
    assert (await async_client.post(url, headers=admin, json=_payload("9440000004"))).status_code == 201
    full = await async_client.post(url, headers=admin, json=_payload("9440000005"))
    assert (full.status_code, full.json()["error_code"]) == (400, "SLOT_UNAVAILABLE")
    again = await async_client.post(
        url, headers=admin, json=_payload("9440000004", blood_collection_time_slot="10:00")
    )
    assert (again.status_code, again.json()["error_code"]) == (409, "ALREADY_ENROLLED")
    assert await _people(test_db_session, camp) == 1


@pytest.mark.parametrize(
    "values",
    [
        {"payment_type": "paid_by_patient"},
        {"blood_collection_type": "home_collection"},
        {"organization_id": None},
        {"status": "completed"},
        {"status": "cancelled"},
    ],
)
async def test_refused_where_people_cannot_be_added(async_client, test_db_session, admin, make_camp, values):
    camp = await make_camp(**values)
    res = await async_client.post(f"/engagements/{camp}/participants", headers=admin, json=_payload("9440000006"))
    assert (res.status_code, res.json()["error_code"]) == (422, "INVALID_STATE")
    assert await _people(test_db_session, camp) == 0


async def test_needs_a_signed_in_employee(async_client, make_camp):
    camp = await make_camp()
    res = await async_client.post(f"/engagements/{camp}/participants", json=_payload("9440000007"))
    assert res.status_code in (401, 403)
