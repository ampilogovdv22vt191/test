"""Проверка встроенного клиента и HTTP-ответов без сетевого доступа."""
from hashlib import sha256
from io import BytesIO
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import quote

from botocore.response import StreamingBody
from botocore.stub import Stubber


class S3DownloadTest(TestCase):
    def setUp(self):
        """Подменяем только ответы AWS, оставляем настоящий клиент boto3."""
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        settings = dict(
            BATCH_DATABASE_URL="sqlite+pysqlite:///:memory:", BATCH_WORK_DIR=temp.name,
            S3_BUCKET="files", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
        )
        with patch.dict("os.environ", settings, clear=True), patch.dict("sys.modules"):
            from server import app
            self.s3 = app.extensions["s3"]
            self.http = app.test_client()
            self.addCleanup(app.extensions["batch_upload"].db.engine.dispose)
        self.stub = Stubber(self.s3.client)
        self.stub.activate()
        self.addCleanup(self.stub.deactivate)
        self.addCleanup(self.stub.assert_no_pending_responses)
        self.key = "docs/отчёт 1.pdf"
        self.params = dict(Bucket="files", Key=self.key)

    def test_upload_and_duplicate(self):
        stream = BytesIO(b"abc")
        stream.seek(2)
        params = dict(self.params, Body=stream, IfNoneMatch="*")
        self.stub.add_response("put_object", {}, params)
        self.assertEqual(self.s3.upload_file(stream, self.key), sha256(b"abc").hexdigest())
        self.assertEqual(stream.tell(), 0)
        self.stub.add_client_error("put_object", "PreconditionFailed", http_status_code=412)
        with self.assertRaises(FileExistsError):
            self.s3.upload_file(stream, self.key)

    def test_download(self):
        raw = BytesIO(b"a" * 1100000)
        result = dict(Body=StreamingBody(raw, 1100000), ContentLength=1100000)
        self.stub.add_response("get_object", result, self.params)
        with self.http.get("/download", query_string={"key": self.key}) as response:
            self.assertEqual(response.status_code, 200)
            self.assertLess(raw.tell(), 1100000)
            self.assertEqual(response.content_length, 1100000)
            self.assertIn(quote("отчёт 1.pdf"), response.headers["Content-Disposition"])
            self.assertEqual(response.data, b"a" * 1100000)
        self.assertTrue(raw.closed)

    def test_errors(self):
        for suffix in ("", "?key=../a", "?key=a&key=b", "?key="):
            self.assertEqual(self.http.get("/download" + suffix).status_code, 400)
        self.stub.add_client_error("get_object", "NoSuchKey", http_status_code=404)
        self.assertEqual(self.http.get("/download?key=a").status_code, 404)
        self.stub.add_client_error("get_object", "NoSuchBucket", http_status_code=404)
        with self.assertLogs("server", level="ERROR"):
            self.assertEqual(self.http.get("/download?key=a").status_code, 503)
