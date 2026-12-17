# [S3] Готовый клиент для загрузки и скачивания одного объекта.
import os
from hashlib import sha256
from typing import BinaryIO

import boto3
from botocore.exceptions import ClientError

from batch_upload.storage import CHUNK_SIZE, key_parts


class S3Client:
    """Работает с одним бакетом. Ключи доступа boto3 получает из окружения."""

    def __init__(self):
        """Создаёт общий клиент процесса. Для AWS адрес можно не задавать."""
        self.bucket = os.environ["S3_BUCKET"]
        self.client = boto3.client(
            "s3",
            endpoint_url=os.getenv("S3_ENDPOINT_URL") or None,
            region_name=os.getenv("AWS_DEFAULT_REGION") or "us-east-1",
        )

    def upload_file(self, stream: BinaryIO, key: str) -> str:
        """Загружает перематываемый поток и возвращает SHA-256 содержимого."""
        key_parts(key)
        # Считаем хеш частями, чтобы не создавать ещё одну копию файла в памяти.
        stream.seek(0)
        digest = sha256()
        while chunk := stream.read(CHUNK_SIZE):
            digest.update(chunk)
        stream.seek(0)
        try:
            # S3 проверяет отсутствие ключа в момент записи, в том числе
            # когда два запроса одновременно загружают файл с одним именем.
            self.client.put_object(Bucket=self.bucket, Key=key, Body=stream, IfNoneMatch="*")
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("PreconditionFailed", "412"):
                raise FileExistsError(key) from exc
            raise
        return digest.hexdigest()

    def download_file(self, key: str) -> tuple[BinaryIO, int]:
        """Открывает объект и возвращает поток и размер. Поток закрывает вызывающий код."""
        key_parts(key)
        try:
            result = self.client.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "NoSuchKey":
                raise FileNotFoundError(key) from exc
            raise
        return result["Body"], result["ContentLength"]
