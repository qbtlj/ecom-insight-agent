import asyncio
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.models import Base  # noqa: E402
from app.db.session import dispose_engine, init_db  # noqa: E402


async def main() -> None:
    try:
        await init_db()
        tables = sorted(Base.metadata.tables.keys())
        print(f"Database initialized successfully. Tables: {', '.join(tables)}")
    finally:
        await dispose_engine()


if __name__ == "__main__":
    asyncio.run(main())
