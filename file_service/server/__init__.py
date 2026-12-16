import os

from flask import Flask
from flask_cors import CORS
from flask_restful import Api
from werkzeug.utils import import_string

from batch_upload import init_batch
from .resources import Health, Upload  # [SINGLE] Синхронная загрузка одного файла.
from .s3_storage import S3Storage  # [S3] Подключаем адаптер загрузки.


# В действующем сервисе этот объект и его настройки уже есть.
app = Flask(__name__)
CORS(app)
api = Api(app)
api.add_resource(Health, "/health")

# [S3] Начало блока создания клиента.
# Если экземпляр уже есть в connections.py, вместо трёх строк ниже
# можно импортировать его через from .connections import s3.
factory_path = os.environ.get("S3_CLIENT_FACTORY", "server.s3_storage:S3Client")
create_s3_client = import_string(factory_path)
s3 = create_s3_client()
app.extensions["s3"] = s3
storage = S3Storage(s3)
# [S3] Конец блока создания клиента.

# [SINGLE] Передаём экземпляр адаптера в ресурс без импорта server из resources.py.
api.add_resource(Upload, "/upload", endpoint="single_upload", resource_class_kwargs={"storage": storage})

file_exists_path = os.environ.get("BATCH_FILE_EXISTS_ERROR")
# Функция вызывается с метаданными файла и результатом записи в S3.
after_save_path = os.environ.get("BATCH_AFTER_SAVE")
init_batch(
    app,
    save_file=storage.save_file,  # [S3] Этот метод воркер вызовет для каждого файла.
    file_exists_error=import_string(file_exists_path) if file_exists_path else FileExistsError,
    after_save=import_string(after_save_path) if after_save_path else None,
)
