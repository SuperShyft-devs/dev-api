"""Turning one message on or off for an engagement leaves its other messages alone."""

from __future__ import annotations

import pytest
from sqlalchemy import text

from tests.helpers.auth import employee_auth_header, seed_employee
from tests.helpers.engagement_types import engagement_type_id
from tests.modules.engagement_notifications.test_notifications_batch import _binding, _service

EVENT = "bookings.blood_test.confirmed"
OTHER = "bookings.blood_test.cancelled"


async def _seed(session, *, eid: int) -> dict[str, str]:
    await session.execute(
        text(
            """
            INSERT INTO engagements (
                engagement_id, engagement_name, engagement_code, engagement_type,
                assessment_package_id, diagnostic_package_id, city, slot_duration,
                start_date, end_date, status, blood_collection_type, payment_type, auto_booking
            )
            VALUES (
                :eid, 'Switch', :code, :etype, 1, 1, 'BLR', 20,
                '2026-12-01', '2026-12-01', 3, 'home_collection', 'paid_by_patient', true
            )
            """
        ),
        {"eid": eid, "code": f"SW{eid}", "etype": await engagement_type_id(session, "blood_test")},
    )
    await _service(session, "switch-wa")
    await session.execute(text("DELETE FROM notification_events WHERE event_code = :e"), {"e": EVENT})
    await seed_employee(session, employee_id=eid)
    await session.commit()
    return employee_auth_header(eid)


def _event(response, code: str = EVENT) -> dict:
    assert response.status_code == 200, response.text
    return next(e for e in response.json()["data"]["events"] if e["event_code"] == code)


@pytest.mark.asyncio
async def test_one_message_turns_on_and_off_alone(async_client, test_db_session):
    eid = 88051
    headers = await _seed(test_db_session, eid=eid)
    await _binding(test_db_session, event_code=EVENT, services=["switch-wa"], type_id=None)
    await test_db_session.commit()
    url = f"/engagements/{eid}/notifications/events/{EVENT}"

    before = await async_client.delete(url, headers=headers)  # already off, so this changes nothing
    assert _event(before)["has_recommended"] is True
    assert _event(before)["engagement_bindings"] == []

    on = await async_client.post(url, headers=headers)
    assert [s["service_key"] for s in _event(on)["engagement_bindings"][0]["notification_services"]] == ["switch-wa"]
    turned_on = [e["event_code"] for e in on.json()["data"]["events"] if e["engagement_bindings"]]
    assert turned_on == [EVENT]
    assert "addable_events" in on.json()["data"]

    again = await async_client.post(url, headers=headers)
    assert len(_event(again)["engagement_bindings"]) == 1

    off = await async_client.delete(url, headers=headers)
    assert _event(off)["engagement_bindings"] == []


@pytest.mark.asyncio
async def test_turning_on_needs_a_recommended_version_and_a_matching_engagement(async_client, test_db_session):
    eid = 88052
    headers = await _seed(test_db_session, eid=eid)
    base = f"/engagements/{eid}/notifications/events"

    nothing = await async_client.post(f"{base}/{EVENT}", headers=headers)
    assert (nothing.status_code, nothing.json()["error_code"]) == (409, "NO_RECOMMENDED_MESSAGE")

    unrelated = await async_client.post(f"{base}/auth.otp_sent", headers=headers)
    assert unrelated.status_code == 400

    missing = await async_client.delete(f"/engagements/999999/notifications/events/{EVENT}", headers=headers)
    assert missing.status_code == 404
    assert (await async_client.post(f"{base}/{EVENT}")).status_code == 401
