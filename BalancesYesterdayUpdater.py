# encoding: utf-8
"""Keep `balances_yesterday` equal to the balances of 24 hours ago.

htn-rest-server reads that table to show how much each balance has changed: the 24H CHANGE
column of the explorer's Addresses page. Nothing else fills it, so without this the column
stays empty. A copy made once a day would be 0 to 24 hours old depending on the time of day;
this keeps it 24 to 25 hours old at any time.

Once an hour, at the full hour (UTC), the filler
  1. writes to `balance_changes` every address whose balance is not what it was an hour
     before, with its balance of now, and
  2. takes the changes that are 24 hours old out of `balance_changes` and puts them into
     `balances_yesterday`.
So `balances_yesterday` is the balances as they were at the full hour 24 hours ago, and
`balance_changes` holds what has changed since then. Only a few addresses change in an hour,
so both steps touch few rows and readers are never held up.

On a database without `balances_yesterday` rows the first round copies all balances; the
table then shows the change since that moment until it is 24 hours old. Rows that are
already there (from this filler, or from a job the filler takes over) stay as the starting
point and are 24 hours behind a day later.

BALANCES_YESTERDAY_COPY says who fills the table:
  not set  the filler, unless the table already has rows when the filler first has
           balances and has never filled it: then another job fills it (for example a cron
           job) and the table is left alone
  true     the filler, always
  false    not the filler"""
import datetime
import logging
import os
import time

_logger = logging.getLogger(__name__)

# The hour (UTC, YYYY-MM-DDTHH) of the filler's last round.
ROUND_KEY = "balances_yesterday_copied"

# How far behind the balances of now the table is kept.
BEHIND = datetime.timedelta(hours=24)

# Seconds between two looks at the clock.
CHECK_SECONDS = 60

# A round waits while the newest block in the database is older than this many seconds:
# after a pause the balances are those of the moment the filler stopped until the blocks since
# then are processed, and the round would write them down as the balances of now.
BEHIND_TIP_SECONDS = 600

# The first round of a database waits until the balances are seeded from the node's UTXO set
# (see BalanceSeeder): before that the table holds only the addresses of the first blocks,
# and every address added by the seeding would show its whole balance as the change of the
# day. It does not wait longer than this many seconds after the start of the filler, in case
# the seeding cannot be done.
FIRST_ROUND_WAIT_SECONDS = 24 * 3600
_started = time.monotonic()


def _is_true(value):
    return value.lower() in ('true', '1', 't', 'y', 'yes')


def _seeding_expected():
    return _is_true(os.getenv("BALANCE_ENABLED", "False")) and \
        _is_true(os.getenv("SEED_BALANCES_FROM_UTXO_SET", "True")) and \
        time.monotonic() - _started < FIRST_ROUND_WAIT_SECONDS


def _mode():
    # main.py imports this module, so a mistyped value must not keep the filler from starting.
    value = os.getenv("BALANCES_YESTERDAY_COPY", "auto").strip().lower()
    if value in ('true', '1', 't', 'y', 'yes'):
        return "true"
    if value in ('false', '0', 'f', 'n', 'no'):
        return "false"
    if value not in ('', 'auto'):
        _logger.warning("BALANCES_YESTERDAY_COPY=%r is not true or false; using auto.", value)
    return "auto"


MODE = _mode()
ENABLED = MODE != "false"

# The balances as of the last round: balances_yesterday, with the newest change of each
# address on top. A change without a balance says that the address had no row any more.
_PREVIOUS = """
    WITH newest AS (
        SELECT DISTINCT ON (script_public_key_address) script_public_key_address, balance
        FROM balance_changes
        ORDER BY script_public_key_address, changed_at DESC
    )
    SELECT coalesce(n.script_public_key_address, y.script_public_key_address) AS script_public_key_address,
           CASE WHEN n.script_public_key_address IS NOT NULL THEN n.balance ELSE y.balance END AS balance
    FROM balances_yesterday y
    FULL JOIN newest n ON n.script_public_key_address = y.script_public_key_address
"""

_WRITE_CHANGES = """
    INSERT INTO balance_changes (changed_at, script_public_key_address, balance)
    SELECT :hour, coalesce(b.script_public_key_address, p.script_public_key_address), b.balance
    FROM balances b
    FULL JOIN (""" + _PREVIOUS + """) p ON p.script_public_key_address = b.script_public_key_address
    WHERE b.balance IS DISTINCT FROM p.balance
"""

# The changes that are old enough, the newest of each address.
_DUE = """
    SELECT DISTINCT ON (script_public_key_address) script_public_key_address, balance
    FROM balance_changes
    WHERE changed_at <= :due
    ORDER BY script_public_key_address, changed_at DESC
"""

_APPLY_GONE = """
    DELETE FROM balances_yesterday y
    USING (""" + _DUE + """) d
    WHERE d.script_public_key_address = y.script_public_key_address AND d.balance IS NULL
"""

_APPLY_BALANCES = """
    INSERT INTO balances_yesterday (script_public_key_address, balance)
    SELECT script_public_key_address, balance FROM (""" + _DUE + """) d WHERE balance IS NOT NULL
    ON CONFLICT (script_public_key_address) DO UPDATE SET balance = EXCLUDED.balance
"""


def roll_if_due(now):
    """Do the round of the hour of `now` (a naive UTC datetime) unless it is done. Returns
    "done" when it is, "empty" when there are no balances yet, "behind" when the blocks in the
    database do not reach the present, "seeding" when the first round waits for the balance
    seeding, and "foreign" when another job fills the table."""
    from sqlalchemy import insert, select, text, update

    from dbsession import session_maker
    from BalanceSeeder import SEEDED_KEY
    from models.Block import Block
    from models.Variable import KeyValueModel

    hour = now.replace(minute=0, second=0, microsecond=0)
    mark = hour.strftime("%Y-%m-%dT%H")
    started = time.monotonic()

    with session_maker() as session:
        if session.execute(text("SELECT 1 FROM balances LIMIT 1")).first() is None:
            return "empty"
        session.execute(text("SET LOCAL lock_timeout = '20s'"))
        # Readers are not held up. Another writer of the table waits for our commit, or we
        # for its.
        session.execute(text("LOCK TABLE balances_yesterday IN SHARE ROW EXCLUSIVE MODE"))
        last = session.execute(select(KeyValueModel.value).where(KeyValueModel.key == ROUND_KEY)).scalar()
        if last == mark:
            return "done"
        has_rows = session.execute(text("SELECT 1 FROM balances_yesterday LIMIT 1")).first() is not None
        if last is None and MODE == "auto" and has_rows:
            return "foreign"
        # Compared the way BlocksProcessor stores it: as local time without a zone.
        newest = session.execute(select(Block.timestamp).order_by(Block.blue_score.desc()).limit(1)).scalar()
        if newest is None or (datetime.datetime.now() - newest).total_seconds() > BEHIND_TIP_SECONDS:
            return "behind"
        if last is None and _seeding_expected() and session.execute(
                select(KeyValueModel.value).where(KeyValueModel.key == SEEDED_KEY)).scalar() is None:
            return "seeding"

        if not has_rows:
            # Nothing to compare with yet: the balances of now are the starting point.
            session.execute(text("DELETE FROM balance_changes"))
            copied = session.execute(text("INSERT INTO balances_yesterday (script_public_key_address, balance) "
                                          "SELECT script_public_key_address, balance FROM balances")).rowcount
            changed = moved = 0
        else:
            copied = 0
            changed = session.execute(text(_WRITE_CHANGES), {"hour": hour}).rowcount
            due = {"due": hour - BEHIND}
            session.execute(text(_APPLY_GONE), due)
            session.execute(text(_APPLY_BALANCES), due)
            moved = session.execute(text("DELETE FROM balance_changes WHERE changed_at <= :due"), due).rowcount
        # The hour is stored with the round: rows without it would look like another job's at
        # the next start.
        if session.execute(update(KeyValueModel).where(KeyValueModel.key == ROUND_KEY)
                           .values(value=mark)).rowcount == 0:
            session.execute(insert(KeyValueModel).values(key=ROUND_KEY, value=mark))
        session.commit()
    if copied:
        _logger.info("balances_yesterday starts with the %s balances of now.", copied)
    else:
        _logger.info("balances_yesterday %s: %s balances changed since the last round, %s changes of 24 hours "
                     "ago moved in (%.2fs).", mark, changed, moved, time.monotonic() - started)
    return "done"


class BalancesYesterdayUpdater(object):
    def loop(self):
        _logger.info("Keeping balances_yesterday 24 hours behind the balances, one round per hour.")
        done_for = None
        told = None
        while True:
            now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
            hour = now.replace(minute=0, second=0, microsecond=0)
            if hour != done_for:
                try:
                    result = roll_if_due(now)
                    if result == "foreign":
                        _logger.info("balances_yesterday has rows that this filler did not write, so another "
                                     "job fills it and it is left alone. Set BALANCES_YESTERDAY_COPY=true to "
                                     "let the filler do it.")
                        return
                    if result == "done":
                        done_for = hour
                        told = None
                    elif result != told:
                        told = result
                        if result == "seeding":
                            _logger.info("The first round of balances_yesterday waits until the balances are "
                                         "seeded from the node.")
                        elif result == "behind":
                            _logger.info("The round of balances_yesterday waits until the blocks in the "
                                         "database reach the present.")
                except Exception as e:
                    # The rows stay as they are; the next look tries again.
                    _logger.warning("balances_yesterday left as it was: %s", e)
            time.sleep(CHECK_SECONDS)
