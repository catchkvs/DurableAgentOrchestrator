from sqlalchemy import create_engine, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session

# 1. Define the base and model
class Base(DeclarativeBase):
    pass

class AgentState(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(50))
    agent_state: Mapped[str] = mapped_column(String(20))

# 2. Connect and create tables
engine = create_engine("sqlite:///example.db")
Base.metadata.create_all(engine)