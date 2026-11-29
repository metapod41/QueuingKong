from datetime import datetime

from pydantic import BaseModel, Field


class UserCreate(BaseModel):
    username: str = Field(min_length=3, max_length=32, pattern=r"^[A-Za-z0-9_]+$")
    # Deliberately simple: full RFC 5322 validation would need another
    # dependency, and real verification happens by sending an email anyway.
    email: str = Field(max_length=254, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    full_name: str | None = Field(default=None, max_length=100)


class User(BaseModel):
    id: int
    username: str
    email: str
    full_name: str | None
    created_at: datetime
