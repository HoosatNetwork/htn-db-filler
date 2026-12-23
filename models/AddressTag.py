from sqlalchemy import Column, String

from dbsession import Base


class AddressTag(Base):
    """A label for a known address. Same table as in htn-rest-server, which serves it."""
    __tablename__ = 'address_tags'

    address = Column(String, primary_key=True)
    label = Column(String, nullable=False)
