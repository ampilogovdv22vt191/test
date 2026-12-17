from hashlib import sha256

from urllib.parse import quote

from flask import Response, current_app, request
from flask_restful import Resource
from sqlalchemy.exc import SQLAlchemyError
from werkzeug.exceptions import BadRequest, RequestEntityTooLarge

from batch_upload.api import read_upload_meta, record_single_upload
from batch_upload.storage import CHUNK_SIZE, key_parts


# [SINGLE] Начало синхронной загрузки одного файла.
class Upload(Resource):
    """Принимает один файл в поле file и возвращает готовую запись истории."""

    def post(self):
        """Сохраняет файл в S3, затем добавляет одну строку в batch_jobs."""

        try:
            files = request.files.getlist("file")
            if len(files) != 1 or len(request.files) != 1 or not files[0].filename:
                raise BadRequest("Передайте один файл в поле file")
            file = files[0]
            filename = file.filename.replace("\\", "/").rsplit("/", 1)[-1]
            key_parts(filename)
            meta = read_upload_meta()
        except ValueError:
            return {"error": "Недопустимое имя файла"}, 400
        except (BadRequest, RequestEntityTooLarge) as exc:
            return {"error": exc.description}, exc.code

        # Поток multipart может находиться на диске. Считаем размер и резервный
        # хеш по частям до вызова клиента, который может закрыть поток.
        limit = current_app.config["BATCH_MAX_FILE_BYTES"]
        size = 0
        digest = sha256()
        while chunk := file.stream.read(CHUNK_SIZE):
            size += len(chunk)
            if size > limit:
                return {"error": "Файл превышает допустимый размер"}, 413
            digest.update(chunk)
        file.stream.seek(0)

        components = current_app.extensions["batch_upload"]
        try:
            # [SINGLE] Здесь выполняется запись файла в S3.
            result = current_app.extensions["s3"].upload_file(file.stream, filename)
        except (FileExistsError, components.file_exists_error):
            return {"error": "Файл уже существует"}, 409
        except Exception:
            current_app.logger.exception("Ошибка загрузки одиночного файла в S3")
            return {"error": "Не удалось записать файл в хранилище"}, 503

        # [SINGLE] В своей ручке добавь этот блок после успешной записи.
        file_hash = result if isinstance(result, str) and result.strip() else digest.hexdigest()
        try:
            history = record_single_upload(
                filename=filename, size=size, file_hash=file_hash, meta=meta
            )
        except SQLAlchemyError:
            current_app.logger.exception("Ошибка сохранения истории одиночной загрузки")
            return {"error": "Файл уже сохранён в S3, запись истории не подтверждена", "hash": file_hash}, 503
        return history, 200


# [SINGLE] Конец синхронной загрузки.


class Health(Resource):
    """Проверка HTTP-сервиса и пример регистрации ресурса через Api."""

    def get(self):
        """Возвращает JSON с признаком, что веб-сервис отвечает на GET /health."""

        return {"status": "ok"}


# [S3] Скачивание одного объекта по его полному ключу в бакете.
class Download(Resource):
    """Отдаёт файл напрямую из S3 без временного файла и обращения к БД."""

    def get(self):
        """Например, GET /download?key=docs/report.pdf вернёт report.pdf."""
        keys = request.args.getlist("key")
        if len(keys) != 1:
            return {"error": "Передайте один параметр key"}, 400
        key = keys[0]
        try:
            filename = key_parts(key)[-1]
        except ValueError:
            return {"error": "Недопустимый ключ файла"}, 400

        try:
            body, size = current_app.extensions["s3"].download_file(key)
        except FileNotFoundError:
            return {"error": "Файл не найден"}, 404
        except Exception:
            current_app.logger.exception("Ошибка открытия файла в S3")
            return {"error": "Не удалось получить файл из хранилища"}, 503

        # Flask читает очередной блок только при отправке ответа.
        # При закрытии ответа освобождаем соединение и при обрыве скачивания.
        response = Response(iter(lambda: body.read(CHUNK_SIZE), b""), mimetype="application/octet-stream")
        response.call_on_close(body.close)
        response.content_length = size
        # Для кириллицы браузер использует filename* в кодировке UTF-8.
        fallback = filename if filename.isascii() else "download"
        response.headers.set("Content-Disposition", "attachment", filename=fallback,
                             **{"filename*": "UTF-8''" + quote(filename, safe="")})
        response.cache_control.no_store = True
        return response
