import os

from flask import Flask
from flask_cors import CORS
from flask_restful import Api
from werkzeug.utils import import_string

from batch_upload import init_batch
from .resources import Download, Health, Upload  # [SINGLE] Синхронная загрузка одного файла.
from .s3_storage import S3Client


# В действующем сервисе этот объект и его настройки уже есть.
app = Flask(__name__)
CORS(app)
api = Api(app)
api.add_resource(Health, "/health")

# [S3] Один клиент для обеих ручек и фоновой обработки ZIP.
factory_path = os.environ.get("S3_CLIENT_FACTORY")
s3 = import_string(factory_path)() if factory_path else S3Client()
app.extensions["s3"] = s3

api.add_resource(Download, "/download")
api.add_resource(Upload, "/upload", endpoint="single_upload")

file_exists_path = os.environ.get("BATCH_FILE_EXISTS_ERROR")
# Функция вызывается с метаданными файла и результатом записи в S3.
after_save_path = os.environ.get("BATCH_AFTER_SAVE")
init_batch(
    app,
    # [S3] Воркер передаёт поток с путём внутри ZIP в атрибуте name.
    save_file=lambda file: s3.upload_file(file, file.name),
    file_exists_error=import_string(file_exists_path) if file_exists_path else FileExistsError,
    after_save=import_string(after_save_path) if after_save_path else None,
)
