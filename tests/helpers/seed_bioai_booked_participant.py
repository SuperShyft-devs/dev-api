"""Shared fixtures for Bio AI PDF registration tests (booked participant + IHR)."""

from __future__ import annotations

from datetime import date, time, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from modules.assessments.models import AssessmentInstance
from modules.engagements.models import Engagement, EngagementParticipant, ParticipantBloodBooking
from modules.reports.models import IndividualHealthReport
from modules.users.models import User
from tests.helpers.archived_blood_report import seed_archived_diagnostic_blood_report


async def seed_bioai_booked_participant(
    test_db_session: AsyncSession,
    *,
    user_id: int,
    engagement_id: int,
    assessment_id: int,
    gender: str = "female",
    booking_id: str | None = "BOOK123",
    report_url: str | None = "https://bio-ai-reports.supershyft.com/r/test-slug",
    engagement_status: str = "running",
    package_id: int = 1,
    assessment_type_code: str = "2",
    create_engagement: bool = True,
) -> None:
    await test_db_session.execute(
        text(
            "INSERT INTO engagement_types (code, display_name, is_active) "
            "VALUES ('regen_bioai', 'Regen BioAI', true) ON CONFLICT (code) DO NOTHING"
        )
    )
    type_row = (
        await test_db_session.execute(
            text("SELECT id FROM engagement_types WHERE code = 'regen_bioai'")
        )
    ).one()
    await test_db_session.execute(
        text(
            "INSERT INTO diagnostic_package (diagnostic_package_id, package_name, diagnostic_provider, status) "
            "VALUES (1, 'Test Diagnostic', 'healthians', 1) ON CONFLICT DO NOTHING"
        )
    )
    await test_db_session.execute(
        text(
            "INSERT INTO assessment_packages (package_id, package_code, display_name, assessment_type_code, status) "
            "VALUES (:pid, :pcode, :dname, :tcode, 1) "
            "ON CONFLICT (package_id) DO UPDATE SET assessment_type_code = EXCLUDED.assessment_type_code"
        ),
        {
            "pid": package_id,
            "pcode": f"PKG{package_id}",
            "dname": f"Package {package_id}",
            "tcode": assessment_type_code,
        },
    )
    test_db_session.add(
        User(
            user_id=user_id,
            first_name="Test",
            last_name="User",
            phone=f"{user_id:010d}",
            age=30,
            gender=gender,
            status="active",
        )
    )
    await test_db_session.flush()
    if create_engagement:
        test_db_session.add(
            Engagement(
                engagement_id=engagement_id,
                engagement_name=f"Engagement {engagement_id}",
                engagement_code=f"ENG-REGEN-{engagement_id}",
                engagement_type=int(type_row[0]),
                assessment_package_id=package_id,
                diagnostic_package_id=1,
                city="Bengaluru",
                slot_duration=20,
                start_date=date.today() - timedelta(days=7),
                end_date=date.today() + timedelta(days=7),
                status=engagement_status,
            )
        )
        await test_db_session.flush()
    participant = EngagementParticipant(
        engagement_id=engagement_id,
        user_id=user_id,
        booked_by_user_id=user_id,
    )
    test_db_session.add(participant)
    await test_db_session.flush()
    if booking_id is not None:
        test_db_session.add(
            ParticipantBloodBooking(
                engagement_participant_id=participant.engagement_participant_id,
                collection_date=date.today() - timedelta(days=1),
                collection_time=time(9, 0),
                booking_id=booking_id,
            )
        )
    test_db_session.add(
        AssessmentInstance(
            assessment_instance_id=assessment_id,
            user_id=user_id,
            package_id=package_id,
            engagement_id=engagement_id,
            status="completed",
            metsights_record_id=f"MS-{assessment_id}",
        )
    )
    if report_url is not None:
        test_db_session.add(
            IndividualHealthReport(
                user_id=user_id,
                engagement_id=engagement_id,
                assessment_instance_id=assessment_id,
                reports={"record_id": f"MS-{assessment_id}"},
                report_url=report_url,
            )
        )
    await test_db_session.commit()
    await seed_archived_diagnostic_blood_report(
        test_db_session,
        user_id=user_id,
        engagement_id=engagement_id,
    )