# Housekeeping cron jobs

CLI jobs that clean up stale rows or orphans without sending participant notifications.

```bash
python -m db.jobs.housekeeping.<job> --yes
```

| Module | What it does | Former CLI path |
|--------|----------------|-----------------|
| `pending_notification_timeout` | Fail WhatsApp/email rows stuck in `pending` with no delivery callback (default 2h); heal mis-ordered webhooks | `expire_stale_notifications` → `housekeeping.expire_stale_notifications` |
| `orphan_camp_report_cleanup` | Delete `camp_reports` rows whose `camp_no` has no engagement | `purge_orphan_camp_reports` → `housekeeping.purge_orphan_camp_reports` |

Business logic: `modules/notifications/expire_stale.py` and `CampReportsService.purge_orphaned_camp_reports`.