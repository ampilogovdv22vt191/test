from contextlib import nullcontext
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
from runpy import run_module
from tempfile import TemporaryDirectory
from threading import Event
from types import ModuleType  # [S3] Тестовый модуль с клиентом.
from unittest import TestCase
from unittest.mock import MagicMock, Mock, call, patch
from uuid import uuid4
from zipfile import ZipFile

from flask import Flask, current_app, request

from batch_upload import init_batch, start_worker
from batch_upload.archive import inspect_zip
from batch_upload.db import Base, Job, Revision
from batch_upload.worker import WorkFile, Worker


class UploadLimitsTest(TestCase):
    def setUp(self):
        """Готовит Flask с временным каталогом и подменёнными БД и хранилищем."""

        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.spool = Path(temporary.name)
        self.app = Flask(__name__)
        self.app.config.update(
            TESTING=True,
            MAX_CONTENT_LENGTH=512,
            BATCH_MAX_ARCHIVE_BYTES=4096,
            BATCH_WORK_DIR=self.spool,
        )
        self.batch = init_batch(self.app, save_file=Mock())
        self.batch.db.session = MagicMock()

        @self.app.post("/existing")
        def existing():
            """Имитирует старый маршрут, который читает всё тело запроса."""

            return {"size": len(request.get_data())}

        self.client = self.app.test_client()

    def test_batch_limit_is_independent_of_the_existing_app_limit(self):
        """Проверяет, что пакетный маршрут принимает тело крупнее старого лимита."""

        body = b"x" * 1024
        result = self.client.post("/upload/batch", data={"archive": (BytesIO(body), "files.zip")})
        self.assertEqual(result.status_code, 202)
        job_id = result.json["job_id"]
        self.assertEqual((self.spool / job_id / "archive.zip").read_bytes(), body)
        self.assertEqual(self.client.post("/existing", data=body).status_code, 413)

    def test_archive_limit_cleans_spool_and_does_not_create_job(self):
        """Проверяет ответ 413 и уборку временных данных при слишком большом ZIP."""

        result = self.client.post("/upload/batch", data={"archive": (BytesIO(b"x" * 4097), "files.zip")})
        self.assertEqual(result.status_code, 413)
        self.assertEqual(list(self.spool.iterdir()), [])
        self.batch.db.session.begin.assert_not_called()

    def test_limits_the_entire_request_and_multipart_parts(self):
        """Проверяет предел всего HTTP-тела и максимальное число частей формы."""

        large = BytesIO(b"x" * (4096 + 256 * 1024))
        self.assertEqual(
            self.client.post("/upload/batch", data={"archive": (large, "files.zip")}).status_code,
            413,
        )
        multipart = {"archive": (BytesIO(b"x"), "files.zip")}
        # [SINGLE] Лимит включает файл и дополнительные поля формы.
        multipart.update({f"field{index}": "x" for index in range(32)})
        self.assertEqual(self.client.post("/upload/batch", data=multipart).status_code, 413)
        self.batch.db.session.begin.assert_not_called()


class WorkerStartupTest(TestCase):
    def test_initializes_then_runs_in_thread_and_releases_the_lock(self):
        """Проверяет подготовку таблиц, запуск и передачу блокировки после остановки."""

        with TemporaryDirectory() as spool:
            db = Mock()
            first = Worker(db, Mock(), {"BATCH_WORK_DIR": spool, "BATCH_WORKER_INTERVAL": 0.1})
            second = Worker(db, Mock(), first.config)
            started = Event()
            first.clean_history = Mock()
            first.recover_interrupted = Mock()
            first.claim = Mock(side_effect=started.set)
            second.clean_history = Mock()
            second.recover_interrupted = Mock()
            second.claim = Mock()
            first.start()
            try:
                self.assertTrue(started.wait(2))
                db.init_schema.assert_called_once_with()
                first.recover_interrupted.assert_called_once_with()
                with self.assertRaises(BlockingIOError):
                    second.start()
            finally:
                first.close()
            self.assertFalse(first.thread.is_alive())
            second.start()
            second.close()
            self.assertEqual(db.init_schema.call_count, 2)



class SambaFileExists(Exception):
    """Пример исключения, которое поднимает существующая библиотека."""

    pass


class SambaCallbackTest(TestCase):
    def setUp(self):
        """Создаёт небольшой ZIP с настоящим data.json и файлом внутри папки."""

        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.spool = Path(temporary.name)
        self.job_id = uuid4()
        self.key = "docs/report.txt"
        self.report_meta = {"filename": "report.txt", "country": "Россия", "city": "Москва"}
        self.payload = b"file contents"
        self.item = WorkFile(uuid4(), self.key, len(self.payload))
        folder = self.spool / str(self.job_id)
        folder.mkdir()
        self.archive = folder / "archive.zip"
        with ZipFile(self.archive, "w") as zip_file:
            zip_file.writestr("data.json", json.dumps([self.report_meta]))
            zip_file.writestr(self.key, self.payload)

        self.save = Mock()
        self.db = Mock()
        self.config = {
            "BATCH_WORK_DIR": self.spool,
            "BATCH_MAX_MEMBERS": 20,
            "BATCH_MAX_UNPACKED_BYTES": 4096,
            "BATCH_MAX_MANIFEST_BYTES": 4096,
            "BATCH_MAX_FILE_BYTES": 4096,
        }
        self.worker = Worker(self.db, self.save, self.config, file_exists_error=SambaFileExists)

    def _run_job(self):
        """Запускает обработку ZIP с подменой только операций PostgreSQL."""

        self.worker.prepare = Mock()
        self.worker.take_file = Mock(side_effect=[self.item, None])
        self.worker.record_file = Mock()
        self.worker.process(self.job_id)

    def test_invalid_country_or_city_fails_before_storage(self):
        """Отклоняет ZIP даже тогда, когда обязательное поле неверно только во второй записи."""

        self.worker.prepare = Mock()
        self.worker.take_file = Mock(return_value=None)
        for field in ("country", "city"):
            for overrides in ({}, {field: ""}, {field: "   "}, {field: None}, {field: 42}):
                with self.subTest(field=field, overrides=overrides):
                    metadata = {**self.report_meta, "filename": "next.txt"}
                    del metadata[field]
                    metadata.update(overrides)
                    with ZipFile(self.archive, "w") as archive:
                        archive.writestr("data.json", json.dumps([self.report_meta, metadata]))
                        archive.writestr(self.key, self.payload)
                        archive.writestr("docs/next.txt", b"next")

                    with patch.object(self.worker, "fail") as fail:
                        self.worker.process(self.job_id)

                    fail.assert_called_once_with(
                        self.job_id,
                        f"В data.json для файла 'next.txt' поле {field} должно быть непустой строкой",
                    )

        self.worker.prepare.assert_not_called()
        self.save.assert_not_called()

    def test_take_file_passes_metadata_to_the_worker(self):
        """Проверяет поля data.json и пустой словарь для старой строки без meta."""

        self.db.session = MagicMock()
        session = self.db.session.begin.return_value.__enter__.return_value
        session.get.return_value = Mock(status="uploading", processed=0, total=1, meta=None)
        metadata = {"filename": "report.txt", "city": "Москва", "country": "Россия", "village": "Пример"}

        for stored_meta, expected in ((metadata, metadata), (None, {})):
            with self.subTest(stored_meta=stored_meta):
                row = Mock(id=self.item.id, archive_path=self.key, size=self.item.size, meta=stored_meta)
                session.scalars.return_value.one.return_value = row

                item = self.worker.take_file(self.job_id)

                self.assertEqual(row.status, "processing")
                self.assertEqual(item.meta, expected)

    def test_passes_bytesio_with_the_relative_name(self):
        """Функция Samba получает открытый BytesIO на первом байте и относительный путь."""

        def save(contents):
            """Проверяет контракт перед тем, как воркер закроет поток."""

            self.assertIsInstance(contents, BytesIO)
            self.assertEqual(contents.name, self.key)
            self.assertEqual(contents.tell(), 0)
            self.assertEqual(contents.read(), self.payload)

        self.save.side_effect = save
        self._run_job()

        self.save.assert_called_once()
        self.worker.record_file.assert_called_once_with(
            self.job_id, self.item.id, "uploaded", None, file_hash=None
        )

    def test_custom_and_builtin_exists_exceptions(self):
        """Оба вида исключения о существующем файле дают статус exists."""

        self.worker.after_save = Mock()
        for exception in (SambaFileExists, FileExistsError):
            with self.subTest(exception=exception):
                self.save.side_effect = exception
                self._run_job()
                self.worker.record_file.assert_called_once_with(
                    self.job_id, self.item.id, "exists", None, file_hash=None
                )

        self.worker.after_save.assert_not_called()

    def test_two_archive_members_keep_distinct_payloads_and_returned_hashes(self):
        """Проверяет запись в Samba и сохранение хеша в метаданных каждого файла."""

        payloads = {"docs/a.txt": b"file A", "other/b.txt": b"file B"}
        metadata = [
            {"filename": "a.txt", "country": "Россия", "city": "Москва", "hash": "from-data-json"},
            {"filename": "b.txt", "country": "Россия", "city": "Тверь"},
        ]
        with ZipFile(self.archive, "w") as archive:
            archive.writestr("data.json", json.dumps(metadata))
            for key, payload in payloads.items():
                archive.writestr(key, payload)

        app = Flask(__name__)
        app.config.update(self.config, BATCH_DATABASE_URL="sqlite+pysqlite:///:memory:")
        saved = {}
        indexed = []
        smbclient = Mock()
        with (
            patch.dict("sys.modules", {"smbclient": smbclient}),
            patch.dict("os.environ", {
                "DEMO_SMB_ROOT": "//samba/uploads",
                "DEMO_SMB_USERNAME": "test",
                "DEMO_SMB_PASSWORD": "test",
                "DEMO_FILE_DELAY_SECONDS": "0",
            }),
        ):
            save_to_samba = run_module("demo.samba_writer")["save_to_samba"]

        def save(file):
            """Вызывает запись со стенда, подменяя ответ SMB локальным буфером."""

            self.assertIs(current_app._get_current_object(), app)
            self.assertEqual(file.tell(), 0)
            with BytesIO() as destination:
                smbclient.open_file.return_value = nullcontext(destination)
                file_hash = save_to_samba(file)
                saved[file.name] = destination.getvalue()
            return file_hash

        def after_save(item, file_hash):
            """Проверяет, что хеш пришёл только после вызова save()."""

            self.assertIs(current_app._get_current_object(), app)
            self.assertIn(item.archive_path, saved)
            indexed.append((item.archive_path, item.meta, file_hash))

        batch = init_batch(app, save_file=save, after_save=after_save)
        self.addCleanup(batch.db.engine.dispose)
        Base.metadata.create_all(batch.db.engine)
        with batch.db.session.begin() as session:
            session.add(Job(id=self.job_id, archive_name="archive.zip"))
            session.add(Revision(id=1, value=0))
        with patch.object(Worker, "start"):
            worker = start_worker(app)

        self.assertEqual(worker.claim(), self.job_id)
        worker.process(self.job_id)
        self.assertEqual(saved, payloads)
        self.assertEqual(
            [rename.args[1] for rename in smbclient.rename.call_args_list],
            [r"\\samba\uploads\docs\a.txt", r"\\samba\uploads\other\b.txt"],
        )
        self.assertEqual(indexed, [
            (key, fields, sha256(payload).hexdigest())
            for (key, payload), fields in zip(payloads.items(), metadata)
        ])
        self.assertNotEqual(indexed[0][2], indexed[1][2])
        response = app.test_client().get(f"/upload/batch/{self.job_id}")
        self.assertEqual(response.status_code, 200)
        details = response.get_json()
        self.assertEqual(details["status"], "done")
        self.assertEqual(
            [(entry["meta"], entry["status"], entry["reason"]) for entry in details["files"]],
            [({**fields, "hash": file_hash}, "uploaded", None) for _, fields, file_hash in indexed],
        )

    def test_after_save_failure_is_recorded_and_next_member_is_processed(self):
        """Фиксирует ошибку обработчика и продолжает чтение того же ZIP."""

        next_key = "docs/next.txt"
        next_item = WorkFile(uuid4(), next_key, 4)
        metadata = [self.report_meta, {**self.report_meta, "filename": "next.txt"}]
        with ZipFile(self.archive, "w") as archive:
            archive.writestr("data.json", json.dumps(metadata))
            archive.writestr(self.key, self.payload)
            archive.writestr(next_key, b"next")
        self.worker.prepare = Mock()
        self.worker.take_file = Mock(side_effect=[self.item, next_item, None])
        self.worker.record_file = Mock()
        self.worker.after_save = Mock(side_effect=[RuntimeError("index unavailable"), None])
        self.save.side_effect = ["first", "second"]

        with self.assertLogs("batch_upload.worker", level="ERROR"):
            self.worker.process(self.job_id)

        self.worker.record_file.assert_has_calls([
            call(self.job_id, self.item.id, "error", "post_save_error", file_hash="first"),
            call(self.job_id, next_item.id, "uploaded", None, file_hash="second"),
        ])
        self.assertEqual(self.save.call_count, 2)

    def test_samba_failure_is_recorded_for_the_file(self):
        """Сбой записи сохраняется в статусе конкретного файла."""

        self.save.side_effect = OSError("samba unavailable")
        with self.assertLogs("batch_upload.worker", level="ERROR"):
            self._run_job()
        self.worker.record_file.assert_called_once_with(
            self.job_id, self.item.id, "error", "storage_error", file_hash=None
        )

    def test_file_limit_is_applied_before_the_archive_member_is_read(self):
        """Превышение лимита отдельного файла исключает его из очереди записи."""

        self.config["BATCH_MAX_FILE_BYTES"] = 1
        self.db.session = MagicMock()
        session = self.db.session.begin.return_value.__enter__.return_value
        session.get.return_value = Mock(status="validating")
        with ZipFile(self.archive) as zip_file:
            entries = inspect_zip(zip_file, max_members=20, max_unpacked=4096, max_manifest=4096)
        self.worker.prepare(self.job_id, entries)

        stored = session.add.call_args.args[0]
        self.assertEqual(stored.status, "error")
        self.assertEqual(stored.reason, "file_too_large")
        self.save.assert_not_called()


# [S3] Проверяем подключение клиента, передачу файлов и хеша.
class S3UploadTest(TestCase):
    def test_s3_client_is_reused_and_returns_hashes(self):
        """Проверяет вызов клиента через Flask, дубликат и передачу хеша."""

        calls = []

        class Client:
            def upload_file(self, file, key):
                """Имитирует метод пользователя для нового и существующего объекта."""

                calls.append((self, key, file.read()))
                if key == "old.txt":
                    raise FileExistsError(key)
                return "s3-hash"

        module = ModuleType("test_s3")
        module.Client = Client
        module.after_save = Mock()
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        settings = {
            "BATCH_WORK_DIR": temporary.name,
            "BATCH_DATABASE_URL": "sqlite+pysqlite:///:memory:",
            "S3_CLIENT_FACTORY": "test_s3:Client",
            "BATCH_FILE_EXISTS_ERROR": "",
            "BATCH_AFTER_SAVE": "test_s3:after_save",
        }
        with patch.dict("os.environ", settings), patch.dict("sys.modules", {"test_s3": module}):
            from server import app

        db = app.extensions["batch_upload"].db
        self.addCleanup(db.engine.dispose)
        Base.metadata.create_all(db.engine)
        with db.session.begin() as session:
            session.add(Revision(id=1, value=0))
        with patch.object(Worker, "start"):
            worker = start_worker(app)

        data = BytesIO()
        with ZipFile(data, "w") as archive:
            metadata = [
                {"filename": name, "country": "Россия", "city": "Москва"}
                for name in ("new.txt", "old.txt")
            ]
            archive.writestr("data.json", json.dumps(metadata))
            archive.writestr("docs/new.txt", b"new")
            archive.writestr("old.txt", b"old")
        data.seek(0)
        client = app.test_client()
        # [SINGLE] Общие параметры сохраняются до того, как воркер возьмёт ZIP.
        response = client.post("/upload/batch", data={
            "archive": (data, "test.zip"),
            "project": "reports",
            "meta": json.dumps({"priority": 2, "city": "Из формы"}),
        })
        self.assertEqual(response.status_code, 202)
        job_id = worker.claim()
        self.assertEqual(str(job_id), response.json["job_id"])
        worker.process(job_id)

        s3 = app.extensions["s3"]
        self.assertEqual(calls, [(s3, "docs/new.txt", b"new"), (s3, "old.txt", b"old")])
        module.after_save.assert_called_once()
        item, file_hash = module.after_save.call_args.args
        self.assertEqual(item.meta, {**metadata[0], "project": "reports", "priority": 2})
        self.assertEqual(file_hash, "s3-hash")
        summary = client.get("/upload/batch").json["jobs"][0]
        self.assertTrue(summary["is_zip"])
        self.assertEqual(summary["job_id"], str(job_id))
        self.assertEqual(summary["meta"]["project"], "reports")
        with db.session() as session:
            job = session.get(Job, job_id)
            self.assertEqual(job.backend, "s3")
            self.assertEqual([row.status for row in job.files], ["uploaded", "exists"])
            self.assertEqual(job.files[0].meta["hash"], "s3-hash")


# [SINGLE] Запускаем настоящую ручку с подменой метода клиента S3.
class SingleUploadTest(TestCase):
    def setUp(self):
        """Настраивает временную историю и клиент S3 с управляемым ответом."""

        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.spool = Path(temporary.name)
        self.s3 = Mock()
        module = ModuleType("test_single")
        module.create_client = Mock(return_value=self.s3)
        settings = {
            "BATCH_WORK_DIR": temporary.name,
            "BATCH_DATABASE_URL": "sqlite+pysqlite:///:memory:",
            "S3_CLIENT_FACTORY": "test_single:create_client",
            "BATCH_FILE_EXISTS_ERROR": "",
            "BATCH_AFTER_SAVE": "",
        }
        with patch.dict("os.environ", settings), patch.dict("sys.modules", {"test_single": module}):
            from server import app

        self.client = app.test_client()
        self.db = app.extensions["batch_upload"].db
        self.addCleanup(self.db.engine.dispose)
        Base.metadata.create_all(self.db.engine)
        with self.db.session.begin() as session:
            session.add(Revision(id=1, value=0))
        with patch.object(Worker, "start"):
            self.worker = start_worker(app)

    def test_single_file_needs_only_one_history_row(self):
        """Список содержит все сведения, а одинаковые хеши имеют разные UUID истории."""

        def upload(stream, key):
            self.assertEqual((key, stream.read()), ("расчёт.pdf", b"report"))
            return "s3-hash"

        self.s3.upload_file.side_effect = upload
        for project in ("A", "B"):
            response = self.client.post("/upload", data={
                "file": (BytesIO(b"report"), "расчёт.pdf"),
                "project": project,
                "hash": "from-form",
                "meta": json.dumps({"tags": ["тест"], "priority": 2}),
            })
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json["job_id"], "s3-hash")
            self.assertFalse(response.json["is_zip"])
            self.assertEqual(response.json["meta"], {
                "filename": "расчёт.pdf", "size": 6, "hash": "s3-hash", "form_hash": "from-form",
                "project": project, "tags": ["тест"], "priority": 2,
            })
        jobs = self.client.get("/upload/batch").json["jobs"]
        self.assertEqual(len(jobs), 2)
        self.assertEqual({job["meta"]["project"] for job in jobs}, {"A", "B"})
        self.assertNotEqual(jobs[0]["history_id"], jobs[1]["history_id"])
        for job in jobs:
            self.assertEqual(job["job_id"], "s3-hash")
            self.assertEqual(job["status"], "done")
            self.assertEqual((job["processed"], job["total"], job["uploaded"]), (1, 1, 1))
            self.assertIsNotNone(job["finished_at"])
        self.assertIsNone(self.worker.claim())
        self.assertEqual(list(self.spool.iterdir()), [])
        with self.db.session() as session:
            self.assertEqual(session.get(Revision, 1).value, 2)
            self.assertTrue(all(not job.files for job in session.query(Job).all()))

    def test_hash_without_client_result(self):
        """Даже если клиент закрыл поток и ничего не вернул, доступен SHA-256."""

        self.s3.upload_file.side_effect = lambda stream, key: stream.close()
        result = self.client.post("/upload", data={"file": (BytesIO(b"abc"), "test.txt")})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json["job_id"], sha256(b"abc").hexdigest())

    def test_no_success_entry_on_invalid_form_or_storage_failure(self):
        """Ошибки приёма и записи исключают добавление файла в историю."""

        self.assertEqual(self.client.post("/upload", data={}).status_code, 400)
        invalid = {"file": (BytesIO(b"abc"), "test.txt"), "meta": "[]"}
        self.assertEqual(self.client.post("/upload", data=invalid).status_code, 400)
        self.client.application.config["BATCH_MAX_FILE_BYTES"] = 2
        large = {"file": (BytesIO(b"abc"), "test.txt")}
        self.assertEqual(self.client.post("/upload", data=large).status_code, 413)
        self.s3.upload_file.assert_not_called()
        self.s3.upload_file.side_effect = FileExistsError
        duplicate = {"file": (BytesIO(b"a"), "test.txt")}
        self.assertEqual(self.client.post("/upload", data=duplicate).status_code, 409)
        self.s3.upload_file.side_effect = OSError("storage unavailable")
        with self.assertLogs("server", level="ERROR"):
            failed = self.client.post("/upload", data={"file": (BytesIO(b"a"), "test.txt")})
        self.assertEqual(failed.status_code, 503)
        self.assertEqual(self.client.get("/upload/batch").json["jobs"], [])


class JobFilesTest(TestCase):
    def test_batch_api_keeps_job_details_and_has_no_file_download(self):
        """Проверяет детали задачи и сохранение собственного маршрута скачивания."""

        with TemporaryDirectory() as spool:
            app = Flask(__name__)
            app.config["BATCH_WORK_DIR"] = spool

            @app.get("/my-download/<name>")
            def own_download(name):
                """Имитирует ручку скачивания действующего приложения."""

                return name

            init_batch(app, save_file=Mock())
            rules = {rule.rule for rule in app.url_map.iter_rules()}
            self.assertIn("/upload/batch/<uuid:job_id>", rules)
            self.assertNotIn("/upload/files/<uuid:file_id>", rules)
            self.assertEqual(app.test_client().get("/my-download/report.txt").data, b"report.txt")
