"""
When a Meta token stops working, and a mail before it does
==========================================================
Every run asks Meta about the token it uses and notes the answer in public.portal_token_status
(Birbal migration 536), which Birbal > Portal logins shows. The token itself is never stored or logged.

  note_token("meta_ads", ACCESS_TOKEN)          Meta took it: note the expiry, mail 14, 7, 3 and 1 days ahead
  note_refused("meta_ads", "API error 190 ...") Meta did not

Nothing here may break a load: every failure is logged and swallowed.

THE REPO AND ITS ACTIONS LOGS ARE PUBLIC: no token, date or account holder goes into a log line.
"""

import logging
import os
from datetime import datetime, timezone

from etl_alerts import send_mail

log = logging.getLogger(__name__)

WARN_DAYS = (14, 7, 3, 1)
NAMES = {"meta_ads": "Meta ads token", "meta_comments": "Meta comments token"}
STOPS = {"meta_ads": "Performance Marketing and the Meta part of Ecom Spends stop updating.",
         "meta_comments": "Ad Comments stops updating."}


def read_expiry(d):
    """(expires_at or None, never_expires, personal) from debug_token's answer.

    Meta gives 0 for "never". A person's token also loses its data access after 90 days unless they sign in
    again; a System User's does not. Birbal's cloud/api/_lib/meta_token.js reads the same answer the same way."""
    personal = d.get("type") == "USER"
    ends = [int(d.get("expires_at") or 0), int(d.get("data_access_expires_at") or 0) if personal else 0]
    ends = [e for e in ends if e > 0]
    return (datetime.fromtimestamp(min(ends), timezone.utc) if ends else None,
            not ends and d.get("expires_at") is not None, personal)


def warning_due(expires_at, warned_days, now):
    """The mail that is due now (14, 7, 3 or 1), or None. One mail per step: warned_days is the last one sent."""
    if not expires_at or expires_at <= now:
        return None
    left = (expires_at - now).total_seconds() / 86400
    step = min((w for w in WARN_DAYS if left <= w), default=None)
    return step if step is not None and (warned_days is None or step < warned_days) else None


def _recipients(cur):
    cur.execute("SELECT recipients FROM public.etl_alert_config WHERE id AND enabled")
    row = cur.fetchone()
    extra = [a.strip() for a in os.getenv("TOKEN_ALERT_TO", "anup@thebakersdozen.in").split(",") if a.strip()]
    return list(dict.fromkeys((list(row[0]) if row else []) + extra))


def _mail(login_id, expires_at, personal, now):
    days = max(1, round((expires_at - now).total_seconds() / 86400))
    name, when = NAMES[login_id], f"{expires_at:%d %b %Y}"
    body = [f"The {name} stops working on {when}. After that, {STOPS[login_id]}", ""]
    if personal:
        body += ["It is one person's token, so it also stops if they change their Facebook password.", ""]
    body += ["To replace it:",
             "  1. Meta Business Settings -> Users -> System users -> Generate new token, with expiry set to Never.",
             f"  2. Paste it in Birbal -> Portal logins -> {name}. The page lists the permissions to tick,",
             "     and checks the token with Meta before it saves it.",
             "     (Can't open that page? Ask an admin to tick Meta tokens for you. Don't send the token by email.)"]
    return f"[ACTION] The {name} expires in {days} day{'' if days == 1 else 's'}", "\n".join(body)


def note_token(login_id, token):
    """Meta has just accepted `token`: note when it ends, and mail if that is near."""
    from meta_insights_sync import API_VERSION, api_call, connect_db       # it imports this module too
    try:
        d = api_call("GET", f"https://graph.facebook.com/{API_VERSION}/debug_token",
                     params={"input_token": token, "access_token": token}, retries=1).get("data") or {}
        expires_at, never, personal = read_expiry(d)
    except Exception as e:                                                  # its text may hold the address: name it only
        log.warning(f"Meta did not say when the token ends ({type(e).__name__})")
        expires_at, never, personal = None, False, False
    try:
        conn = connect_db()
        try:
            with conn.cursor() as cur:
                # another expiry = another token: start the mails over
                cur.execute("""
                    INSERT INTO public.portal_token_status AS s
                        (login_id, ok, reason, expires_at, never_expires, personal, checked_at)
                    VALUES (%s, true, NULL, %s, %s, %s, now())
                    ON CONFLICT (login_id) DO UPDATE SET
                        ok = true, reason = NULL, expires_at = EXCLUDED.expires_at,
                        never_expires = EXCLUDED.never_expires, personal = EXCLUDED.personal, checked_at = now(),
                        warned_days = CASE WHEN s.expires_at IS NOT DISTINCT FROM EXCLUDED.expires_at THEN s.warned_days END
                    RETURNING warned_days
                """, (login_id, expires_at, never, personal))
                warned = cur.fetchone()[0]                                  # the row stays locked until the commit: one mail
                now = datetime.now(timezone.utc)
                step = warning_due(expires_at, warned, now)
                if step is not None and send_mail(*_mail(login_id, expires_at, personal, now), _recipients(cur)):
                    cur.execute("UPDATE public.portal_token_status SET warned_days = %s WHERE login_id = %s", (step, login_id))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        log.exception("Could not note the token's status")


def note_refused(login_id, reason):
    """Meta refused the stored token."""
    from meta_insights_sync import connect_db
    try:
        conn = connect_db()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO public.portal_token_status (login_id, ok, reason, checked_at) VALUES (%s, false, %s, now())
                    ON CONFLICT (login_id) DO UPDATE SET ok = false, reason = EXCLUDED.reason, checked_at = now()
                """, (login_id, str(reason)[:300]))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        log.exception("Could not note that the token was refused")
