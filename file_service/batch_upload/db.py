from datetime import datetime, timedelta, timezone
from uuid import UUID

from sqlalchemy import BigInteger, DateTime, ForeignKey, Index, JSON, String, Text, create_engine, delete, inspect, true, update
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, sessionmaker


# Активные задачи видны в ленте независимо от возраста. Восстановление после
# сбоя касается только задач, которые уже взял воркер.
ACTIVE = ("queued", "validating", "uploading", "cancelling")
IN_PROGRESS = ACTIVE[1:]


def now() -> datetime:
    """Возвращает текущее время UTC с часовым поясом для записей и сроков хранения."""

    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class Job(Base):
    """Запись истории для одного ZIP или одного синхронно загруженного файла."""

    __tablename__ = "batch_jobs"
    __table_args__ = (Index("batch_jobs_queue", "status", "created_at"),)

    id: Mapped[UUID] = mapped_column(primary_key=True)
    archive_name: Mapped[str] = mapped_column(Text)
    # [SINGLE] У старых записей is_zip=True. У одиночного файла все данные
    # лежат в meta этой строки, у архива здесь общие параметры формы.
    is_zip: Mapped[bool] = mapped_column(default=True, server_default=true())
    meta: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    # [S3] Для новых записей в существующей колонке по умолчанию ставим s3.
    backend: Mapped[str] = mapped_column(String(80), default="s3")
    status: Mapped[str] = mapped_column(String(24), default="queued")
    total: Mapped[int | None]
    processed: Mapped[int] = mapped_column(default=0)
    uploaded: Mapped[int] = mapped_column(default=0)
    exists: Mapped[int] = mapped_column(default=0)
    errors: Mapped[int] = mapped_column(default=0)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    files: Mapped[list["JobFile"]] = relationship(order_by="JobFile.position")

    # [SINGLE] Внутренний UUID различает даже две загрузки одинаковых байтов.
    @property
    def job_id(self) -> str:
        """Для фронтенда возвращает UUID архива либо хеш одиночного файла."""

        return str(self.id) if self.is_zip else self.meta["hash"]


class JobFile(Base):
    """Результат сопоставления записи из data.json или файла без метаданных."""

    __tablename__ = "batch_files"
    __table_args__ = (Index("batch_files_job_status_position", "job_id", "status", "position"),)

    id: Mapped[UUID] = mapped_column(primary_key=True)
    job_id: Mapped[UUID] = mapped_column(ForeignKey("batch_jobs.id", ondelete="CASCADE"))
    position: Mapped[int]
    filename: Mapped[str] = mapped_column(Text)
    # Воркер передаёт этот путь функции сохранения в атрибуте BytesIO.name.
    archive_path: Mapped[str | None] = mapped_column(Text)
    size: Mapped[int | None] = mapped_column(BigInteger)
    # Здесь хранится запись из data.json. Долговременный индекс хешей храни
    # отдельно от batch_files, поскольку эти строки удаляются по сроку.
    meta: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    status: Mapped[str] = mapped_column(String(24))
    reason: Mapped[str | None] = mapped_column(Text)


class Revision(Base):
    """Единственная строка со счётчиком изменений для SSE."""

    __tablename__ = "batch_revision"

    id: Mapped[int] = mapped_column(primary_key=True)
    value: Mapped[int] = mapped_column(BigInteger)


class Database:
    def __init__(self, url):
        """Создаёт движок PostgreSQL и фабрику независимых сессий.

        SQLAlchemy берёт подключения из пула по мере использования.
        pool_pre_ping проверяет соединение, когда движок берёт его из пула.
        """

        self.engine = create_engine(url, pool_pre_ping=True)
        self.session = sessionmaker(self.engine)

    def init_schema(self) -> None:
        """Создаёт недостающие таблицы и начальную строку ревизии SSE.

        Использует описания таблиц из моделей. Строка id=1 создаётся
        со значением 0 только при первом запуске. Дальше API и воркер
        увеличивают её при каждом изменении видимого состояния.
        """

        from sqlalchemy.dialects.postgresql import insert

        with self.engine.begin() as conn:
            Base.metadata.create_all(conn)
            # [SINGLE] create_all не добавляет колонки в существующую таблицу.
            # Обновляем старую базу один раз до запуска воркера и HTTP-ручек.
            if conn.dialect.name == "postgresql":
                columns = {column["name"] for column in inspect(conn).get_columns(Job.__tablename__)}
                if "is_zip" not in columns:
                    conn.exec_driver_sql(
                        "ALTER TABLE batch_jobs ADD COLUMN IF NOT EXISTS "
                        "is_zip BOOLEAN NOT NULL DEFAULT TRUE"
                    )
                if "meta" not in columns:
                    conn.exec_driver_sql("ALTER TABLE batch_jobs ADD COLUMN IF NOT EXISTS meta JSON")
            conn.execute(insert(Revision).values(id=1, value=0).on_conflict_do_nothing())

    def delete_expired_jobs(self, retention_hours: int) -> int:
        """Удаляет задачи, срок хранения которых истёк после finished_at.

        В выборку попадают завершённые задачи. Связанные строки
        batch_files удаляет PostgreSQL через внешний ключ. Если были
        удаления, меняет ревизию SSE. Возвращает число удалённых задач.
        """

        cutoff = now() - timedelta(hours=retention_hours)
        with self.session.begin() as session:
            # PostgreSQL сам удалит связанные batch_files через ON DELETE CASCADE.
            result = session.execute(
                delete(Job)
                .where(Job.finished_at <= cutoff, Job.status.not_in(ACTIVE))
                .execution_options(synchronize_session=False)
            )
            if result.rowcount:
                bump_revision(session)
            return result.rowcount


def bump_revision(session) -> None:
    """Увеличивает счётчик изменений SSE в переданной транзакции.

    Фронтенд получает уведомление только после фиксации той же транзакции,
    которая изменила задачу, файл или историю.
    """

    session.execute(update(Revision).where(Revision.id == 1).values(value=Revision.value + 1))
