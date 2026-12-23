# encoding: utf-8

import logging
import os
import time
import urllib.request

from helper.validate_tags import MAX_FILE_BYTES, validate_text

# The shared list of address labels of the Hoosat explorers. Labels are changed there by
# pull request; this copies the list into the address_tags table, which htn-rest-server
# serves as /addresses/tags/csv. An empty ADDRESS_TAGS_URL turns the copying off.
DEFAULT_URL = "https://raw.githubusercontent.com/HoosatNetwork/htn-explorer/main/tags/address-tags.csv"
URL = os.getenv("ADDRESS_TAGS_URL", DEFAULT_URL).strip()
DEFAULT_REFRESH_SECONDS = 3600
FETCH_TIMEOUT_SECONDS = 60

_logger = logging.getLogger(__name__)


def _refresh_seconds():
    # main.py imports this module, so a mistyped interval must not keep the filler from starting.
    value = os.getenv("ADDRESS_TAGS_REFRESH_SECONDS", str(DEFAULT_REFRESH_SECONDS))
    try:
        return max(60, int(value))
    except ValueError:
        _logger.warning("ADDRESS_TAGS_REFRESH_SECONDS=%r is not a number of seconds; using %s.",
                        value, DEFAULT_REFRESH_SECONDS)
        return DEFAULT_REFRESH_SECONDS


REFRESH_SECONDS = _refresh_seconds()


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    # A list that has moved should fail loudly, not be followed to another place.
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("the list has moved to %s (HTTP %s); redirects are not followed, "
                         "set ADDRESS_TAGS_URL to its new address" % (newurl, code))


def fetch(url):
    """Return the bytes of the list at url. HTTPS only, at most the validator's size limit."""
    if not url.startswith("https://"):
        raise ValueError("ADDRESS_TAGS_URL must start with https://")
    opener = urllib.request.build_opener(_NoRedirect)
    with opener.open(url, timeout=FETCH_TIMEOUT_SECONDS) as response:
        # One byte more than allowed, so that validate_text refuses a longer file.
        return response.read(MAX_FILE_BYTES + 1)


def checked_rows(raw):
    """Return {address: label} of a list that passes every rule, otherwise raise ValueError."""
    rows, problems = validate_text(raw)
    if problems:
        shown = "; ".join(("line %d: %s" % (line, message)) if line else message
                          for line, message in problems[:5])
        raise ValueError("%d problem(s): %s" % (len(problems), shown))
    return dict(rows)


def replace_tags(new_rows):
    """Make address_tags equal to new_rows in one transaction. Returns a short description
    of what changed, or None when the table already held the list."""
    from dbsession import session_maker
    from models.AddressTag import AddressTag

    with session_maker() as session:
        old_rows = dict(session.query(AddressTag.address, AddressTag.label).all())
        if old_rows == new_rows:
            return None
        added = len(new_rows.keys() - old_rows.keys())
        removed = len(old_rows.keys() - new_rows.keys())
        relabelled = sum(1 for address, label in new_rows.items()
                         if address in old_rows and old_rows[address] != label)
        # Readers see the old rows until the commit, and an error leaves them as they were.
        session.query(AddressTag).delete()
        session.flush()
        session.add_all([AddressTag(address=address, label=label) for address, label in new_rows.items()])
        session.commit()
    return "%d rows, %d added, %d removed, %d relabelled" % (len(new_rows), added, removed, relabelled)


class AddressTagsUpdater(object):
    def update(self):
        change = replace_tags(checked_rows(fetch(URL)))
        if change:
            _logger.info("Address tags replaced from %s: %s", URL, change)
        else:
            _logger.debug("Address tags unchanged.")

    def loop(self):
        _logger.info("Copying address tags from %s every %ss.", URL, REFRESH_SECONDS)
        while True:
            try:
                self.update()
            except Exception as e:
                # A list that cannot be fetched, does not pass the check or cannot be
                # written leaves the rows as they are; the next round tries again.
                _logger.warning("Address tags left as they were: %s", e)
            time.sleep(REFRESH_SECONDS)
