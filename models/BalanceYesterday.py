from sqlalchemy import Column, String, BigInteger, TIMESTAMP, UniqueConstraint, Index

from dbsession import Base


class BalanceYesterday(Base):
    """The balances of 24 hours ago. Same table as in htn-rest-server, which serves it."""
    __tablename__ = 'balances_yesterday'

    script_public_key_address = Column(String, primary_key=True)
    balance = Column(BigInteger, default=0)

    __table_args__ = (
        UniqueConstraint('script_public_key_address', name='balances_yesterday_address_key'),
        Index("idx_balance_yesterday_balance", "balance"),
    )


class BalanceChange(Base):
    """What has changed since the moment balances_yesterday shows: one row per address and
    full hour (UTC) at which its balance was found changed, with the balance of that hour.
    No balance means that the address had no row in balances any more."""
    __tablename__ = 'balance_changes'

    script_public_key_address = Column(String, primary_key=True)
    changed_at = Column(TIMESTAMP(timezone=False), primary_key=True)
    balance = Column(BigInteger)

    __table_args__ = (
        Index("idx_balance_changes_changed_at", "changed_at"),
    )
