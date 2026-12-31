# Remainder / reminder cron jobs

CLI entrypoints for scheduled notification **reminders** (participant and staff).
Run as:

```bash
python -m db.jobs.remainders.<job> --yes
```

| Module | Event / purpose | Former name |
|--------|-----------------|-------------|
| `pretest_blood_day_before` | Pretest guidelines day before blood collection | `dispatch_pretest_reminders` |
| `booking_guide` | Staff/phlebo booking guide (blood collection tomorrow) | `dispatch_booking_guide_reminders` |
| `consultation_guide` | Staff/expert consultation guide (consult tomorrow) | `dispatch_consultation_guide_reminders` |
| `questionnaire` | Questionnaire before/after engagement date | `dispatch_questionnaire_reminders` |
| `consultation_ready_to_book` | Participant “consultation ready to book” | `dispatch_consultation_notifications` |
| `consultation_day_of` | Participant morning-of consultation remainder | `dispatch_consultation_remainder_notifications` |

Business logic stays in `modules/notifications/*`; only the job package paths moved here.