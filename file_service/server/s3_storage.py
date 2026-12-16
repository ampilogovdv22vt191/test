# [S3] Весь файл добавлен для подключения твоего клиента.
from io import BytesIO
from typing import BinaryIO  # [SINGLE] Подходит и поток multipart, и BytesIO.


# [S3] Сюда вставь свой класс S3Client или импортируй его из проекта.
# Если клиент уже есть в другом модуле, укажи путь к нему в S3_CLIENT_FACTORY.


class S3Storage:
    """Связывает клиент S3 основного сервиса с обработчиком ZIP."""

    def __init__(self, client):
        """Получает готовый экземпляр клиента. Он используется для всех файлов."""

        self.client = client

    def save_file(self, file: BytesIO) -> object:
        """Загружает один файл в S3 и передаёт результат записи воркеру.

        В file.name лежит путь внутри архива, например docs/report.pdf.
        При необходимости подстрой вызов ниже под сигнатуру своего метода.
        Верни строку хеша для meta.hash и after_save. При дубликате клиент
        должен поднять FileExistsError или исключение из BATCH_FILE_EXISTS_ERROR.
        """

        return self.upload_stream(file, file.name)

    # [SINGLE] Оба маршрута передают данные в один и тот же метод клиента.
    def upload_stream(self, stream: BinaryIO, key: str) -> object:
        """Передаёт клиенту поток с позиции 0 и отдельный ключ объекта в S3."""

        # [S3] Здесь укажи имя метода и порядок аргументов своего клиента.
        return self.client.upload_file(stream, key)
