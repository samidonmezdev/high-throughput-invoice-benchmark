import os
from dataclasses import dataclass
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv())

@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str
    default_workers: int
    default_batch_size: int
    default_partitions: int

    @property
    def conn_str(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.dbname}"

def get_db_config() -> DatabaseConfig:
    return DatabaseConfig(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "invoicedb"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "postgres"),
        default_workers=int(os.getenv("DEFAULT_WORKERS", str(os.cpu_count() or 4))),
        default_batch_size=int(os.getenv("DEFAULT_BATCH_SIZE", "25000")),
        default_partitions=int(os.getenv("DEFAULT_PARTITIONS", "16")),
    )
