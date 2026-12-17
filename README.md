так, забудь все что ты вчера написал, напиши класс для работы с s3 хранилищем(допустим с методами загрузки в хранилище и скачки оттуда, напиши в resources ручку которая будет скачивать один файл) Вот так давай пока сделай
Работа заняла 3 мин 16 с
Готово, изменения внёс в test3/file_service. Пока занимаемся только работой с S3. Воркер, PostgreSQL и историю загрузок не менял.

Новый код выделил комментариями # [S3].
1. Класс для работы с S3
В файле [server/s3_storage.py (line 13)](/Users/dmitry-dav/Projects/test3/file_service/server/s3_storage.py:13) добавил класс S3Client, использующий библиотеку boto3.

У него три метода.
Метод	Что делает
__init__()	Создаёт клиент для подключения к S3
upload_file(stream, key)	Загружает файл и возвращает SHA-256
download_file(key)	Получает поток файла и его размер
Использовать его можно примерно так.

Загрузка файла
s3 = current_app.extensions["s3"]

file = request.files["file"]

file_hash = s3.upload_file(
    file.stream,
    file.filename
)
Если объект с таким ключом уже существует, метод вызывает FileExistsError.

Скачивание файла
s3 = current_app.extensions["s3"]

stream, size = s3.download_file("report.pdf")
BytesIO для загрузки необязателен. Можно передавать непосредственно file.stream из Flask или BytesIO из обработчика архивов.
2. Ручка скачивания
В [server/resources.py (line 86)](/Users/dmitry-dav/Projects/test3/file_service/server/resources.py:86) добавил класс Download.

В [server/__init__.py (line 27)](/Users/dmitry-dav/Projects/test3/file_service/server/__init__.py:27) зарегистрировал его.
api.add_resource(Download, "/download")
Теперь можно отправлять запросы.
GET /download?key=report.pdf
Если файл лежит внутри каталога в S3.
GET /download?key=documents/report.pdf
HTTP-статус	Результат
200	Возвращается сам файл
400	Некорректный ключ
404	Файл не найден
503	Ошибка обращения к S3
Скачивание потоковое. Даже если файл весит несколько гигабайт, сервис будет передавать его частями по 1 МиБ.
3. Настройки подключения
В [.env.batch.example](/Users/dmitry-dav/Projects/test3/file_service/.env.batch.example) добавил настройки.
S3_BUCKET=files
S3_ENDPOINT_URL=https://s3.example.org
AWS_DEFAULT_REGION=us-east-1

AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
В [requirements.txt](/Users/dmitry-dav/Projects/test3/file_service/requirements.txt) добавил зависимость.
boto3>=1.36,<2
Клиент создаётся один раз при запуске сервиса. В любой ручке его можно получить через current_app.extensions["s3"].
4. Что проверил
Все 20 тестов прошли успешно, включая новые проверки загрузки, дубликатов, скачивания и обработки ошибок.

Реальное подключение к твоему S3 пока не проверял. Также в примере у ручки скачивания пока нет авторизации, поэтому перед публикацией нужно подключить твою проверку прав доступа.

у тебя есть S3client и s3storage зачем два класса?
Сейчас у них разные задачи.

S3Client — непосредственно работает с S3 через boto3. Загружает файлы, скачивает их и возвращает хеш.

S3Storage — промежуточный класс, который связывает воркер с S3Client. Он остался с того момента, когда мы планировали подключать твою собственную библиотеку.

Сейчас цепочка вызовов выглядит так.
Worker
    -> S3Storage.save_file(file)
        -> S3Storage.upload_stream(file, file.name)
            -> S3Client.upload_file(file, file.name)
На текущем этапе я бы убрал S3Storage полностью. Он практически ничего полезного не делает.

Можно оставить один класс S3Client с тремя методами.
class S3Client:

    def __init__(self):
        # Подключение к S3

    def upload_file(self, stream, key):
        # Загрузка файла

    def download_file(self, key):
        # Скачивание файла

    def save_file(self, file):
        # Метод для воркера
        return self.upload_file(file, file.name)
И в server/__init__.py просто создать экземпляр.
s3 = S3Client()

app.extensions["s3"] = s3

init_batch(
    app,
    save_file=s3.save_file,
    after_save=after_save,
)
Всё. Один класс, один экземпляр, который используется и в ручках, и в воркере.

Пока код не менял.

оставь пока чисто класс для работы с s3 s3client я так понимаю
Работа заняла 48 с
Готово, удалил S3Storage полностью.

Теперь в [server/s3_storage.py](/Users/dmitry-dav/Projects/test3/file_service/server/s3_storage.py) остался только один класс S3Client с тремя методами.
- __init__() — создание клиента.
- upload_file() — загрузка файла.
- download_file() — скачивание файла.
В [server/__init__.py](/Users/dmitry-dav/Projects/test3/file_service/server/__init__.py) создаётся один экземпляр клиента для всего сервиса.

В [server/resources.py](/Users/dmitry-dav/Projects/test3/file_service/server/resources.py) ручки обращаются к нему напрямую.

Воркер тоже использует этот же экземпляр.

Все 20 тестов прошли успешно. Реальное подключение к S3 не проверял.

а вот ручка скачивая, нормально на фронте будет работать, чтобы видно было что файл скачивается?
Да, текущая ручка скачивания уже подходит для отображения прогресса загрузки на фронтенде.

В server/resources.py за это отвечают следующие строки.
response = Response(
    iter(lambda: body.read(CHUNK_SIZE), b""),
    mimetype="application/octet-stream"
)

response.content_length = size
Файл передаётся частями по 1 МиБ, а заголовок Content-Length сообщает браузеру полный размер файла.

Есть два варианта реализации на фронтенде.
1. Стандартное скачивание через браузер
window.location.href = "/download?key=report.pdf";
Браузер самостоятельно покажет прогресс скачивания, скорость и оставшееся время в своём менеджере загрузок.

Это оптимальный вариант для больших файлов, в том числе гигабайтных.
2. Собственный прогресс-бар на фронтенде
Например, через Axios.
const response = await axios.get("/download", {
    params: {
        key: "report.pdf"
    },
    responseType: "blob",

    onDownloadProgress: (event) => {
        if (event.total) {
            const percent = Math.round(
                (event.loaded / event.total) * 100
            );

            console.log(`Скачано ${percent}%`);
        }
    }
});

const url = URL.createObjectURL(response.data);

const link = document.createElement("a");
link.href = url;
link.download = "report.pdf";
link.click();

setTimeout(() => URL.revokeObjectURL(url), 60000);
Тогда можно прямо в интерфейсе сайта отображать примерно такое.
Скачивание report.pdf

████████████░░░░░░░░  60%

600 МБ из 1000 МБ
Но при использовании blob браузеру потребуется получить файл целиком до его сохранения через ссылку, что нежелательно для очень больших файлов.
Что я рекомендую тебе
Учитывая, что у тебя могут быть гигабайтные файлы, я бы оставил стандартное скачивание через браузер.

На стороне бэкенда уже есть всё необходимое для этого.
- Потоковая передача файла.
- Передача полного размера файла.
- Передача имени файла.
- Поддержка кириллицы в имени.
- Освобождение соединения с S3 при прерывании скачивания.
Единственное, что я бы в дальнейшем добавил, — поддержку HTTP Range, чтобы при обрыве соединения браузер мог продолжить скачивание с места остановки. Сейчас эта возможность не реализована.

просто как будто у меня как то также было но все равно не сразу в загрузку браузера летело скачивание если большой файл
Да, такое вполне может быть. Тут важно разобраться, на каком этапе возникает задержка.

Допустим, ты скачиваешь файл размером 5 ГБ.
Как сейчас работает наша ручка
body, size = current_app.extensions["s3"].download_file(key)
Внутри вызывается:
result = self.client.get_object(
    Bucket=self.bucket,
    Key=key
)
get_object() возвращает поток StreamingBody. Ждать, пока все 5 ГБ скачаются из S3 на сервер, не требуется.

Далее Flask начинает отдавать файл частями по 1 МиБ.
S3 → Flask → Браузер
    1 МиБ   1 МиБ
    1 МиБ   1 МиБ
    1 МиБ   1 МиБ
Поэтому скачивание должно появляться в браузере практически сразу после получения первых данных.
Почему у тебя могла быть задержка
1. Файл сначала полностью загружался в оперативную память сервера.

Например, если раньше было так.
data = response["Body"].read()
return send_file(BytesIO(data), ...)
Тогда действительно придётся ждать получения всех 5 ГБ из хранилища.

2. Фронтенд скачивал файл через Axios или Fetch с преобразованием в Blob.
const response = await axios.get(url, {
    responseType: "blob"
});
Тогда браузер может показать файл в менеджере загрузок только после полного получения ответа JavaScript-кодом. Даже если бэкенд работает потоково.

3. Перед Flask стоит Nginx с включённой буферизацией.

Если у тебя есть Nginx, стоит проверить его настройки. Для скачивания можно отключить буферизацию ответа.
location /download {
    proxy_pass http://file_service:5000;
    proxy_buffering off;
}
Также со стороны Flask можно добавить заголовок.
response.headers["X-Accel-Buffering"] = "no"
4. Ожидание первого блока данных.

Сейчас у нас размер блока составляет 1 МиБ. Можно уменьшить его для скачивания до 64 КиБ, чтобы быстрее начинать передачу при медленном соединении с S3.
Как бы я сделал в твоём случае
На бэкенде оставил бы потоковую передачу, добавил X-Accel-Buffering и уменьшил размер блока до 64 КиБ.

На фронтенде использовал бы обычную ссылку.
<a href="/download?key=report.pdf">
    Скачать файл
</a>
Тогда скачиванием будет управлять сам браузер.

А у тебя раньше на фронтенде скачивание происходило через Axios с responseType: "blob" или просто переходом по ссылке на ручку скачивания? Есть вероятность, что задержка была именно там.

так, вот у нас есть два метода в классе s3client upload_file и download_file. Метод upload_file мне нужно использовать в worker тоже, помнишь как я свои функции прокидываk допустим для загрузки в samba, так вот сейчас это метод класса, что то поменялось или также можно его прокидывать?
Да, метод класса можно прокидывать точно так же, как раньше функцию для Samba. Более того, сейчас у нас это уже реализовано.

Раньше было примерно так.
from .utils import save_to_samba

init_batch(
    app,
    save_file=save_to_samba,
    after_save=after_save,
)
Теперь в server/__init__.py можно сделать так.
from .s3_storage import S3Client

s3 = S3Client()

init_batch(
    app,
    save_file=lambda file: s3.upload_file(file, file.name),
    after_save=after_save,
)
Зачем здесь lambda?
Потому что воркер сейчас передаёт только один аргумент.
file_hash = self.save_file(file)
А наш метод принимает два аргумента.
def upload_file(self, stream, key):
Поэтому lambda дополнительно передаёт имя файла.
lambda file: s3.upload_file(file, file.name)
Это полностью аналогично обычной функции.
def save_to_s3(file):
    return s3.upload_file(file, file.name)
Можно ли вообще без lambda?
Да, если изменить метод upload_file следующим образом.
def upload_file(self, stream, key=None):
    if key is None:
        key = stream.name

    # Далее логика загрузки в S3
Тогда можно напрямую передать метод экземпляра.
s3 = S3Client()

init_batch(
    app,
    save_file=s3.upload_file,
    after_save=after_save,
)
При этом вызов из обычной ручки тоже продолжит работать.
s3.upload_file(file.stream, filename)
Я бы выбрал именно последний вариант. Код получается проще, а сам воркер вообще менять не потребуется.

Пока ничего в файлах не менял.

так я просто в воркере перепишу чтобы 2 параметра передавалось как нужно и все, я именно про прокидывание метода как функуцию мы делали
Да, абсолютно так же. Передаёшь метод экземпляра класса без скобок.
s3 = S3Client()

init_batch(
    app,
    save_file=s3.upload_file,
    after_save=after_save,
)
А в воркере вызываешь:
file_hash = self.save_file(file, file.name)
Python автоматически запоминает экземпляр s3 при передаче метода, поэтому self передавать вручную не нужно.

Главное — передавать именно s3.upload_file без скобок. Дополнительно менять механизм прокидывания функции не потребуется.

допустим, теперь, у нас есть ручка загрузки одного файла, верноЮ?
Да, в server/resources.py есть класс Upload, зарегистрированный в server/__init__.py.
api.add_resource(Upload, "/upload", endpoint="single_upload")
POST /upload — синхронная загрузка одного файла.

Сейчас она выполняет следующее:
1. Принимает файл через multipart/form-data в поле file.
2. Проверяет размер файла и параметры формы.
3. Загружает файл в S3 через upload_file().
4. Получает хеш файла.
5. Записывает информацию о загрузке в PostgreSQL через record_single_upload().
6. Возвращает результат клиенту.
Воркер в этой ручке не участвует. Фронтенд получает ответ после завершения загрузки и записи истории.

как происходит запись в постгрес, я просил использовать маппинг job но добавить там просто поле это архив или нет, и ничего особо менять не надо и можно легко туда записывать зипы если надо и файлы отдельно вроде удобно, да?
Работа заняла 7 с
Да, именно так я и сделал. Используется одна общая таблица batch_jobs для одиночных файлов и архивов. Считаю, что для твоей задачи это удобное решение.
1. Что изменилось в маппинге Job
В [db.py (line 24)](/Users/dmitry-dav/Projects/test3/file_service/batch_upload/db.py:24) добавлены всего две колонки.
is_zip: Mapped[bool] = mapped_column(
    default=True,
    server_default=true()
)

meta: Mapped[dict | None] = mapped_column(
    JSON(none_as_null=True)
)
- is_zip — признак архива.
- meta — дополнительная информация о загрузке.
2. Как записывается одиночный файл
После успешной загрузки в S3 в resources.py вызывается функция.
history = record_single_upload(
    filename=filename,
    size=size,
    file_hash=file_hash,
    meta=meta
)
Сама функция находится в [api.py (line 123)](/Users/dmitry-dav/Projects/test3/file_service/batch_upload/api.py:123). Вот как происходит запись в PostgreSQL.
job = Job(
    id=uuid4(),
    is_zip=False,
    archive_name=filename,
    backend=components.backend,
    meta={
        **meta,
        "filename": filename,
        "size": size,
        "hash": file_hash
    },
    status="done",
    total=1,
    processed=1,
    uploaded=1,
    created_at=finished,
    updated_at=finished,
    finished_at=finished,
)

with components.db.session.begin() as session:
    session.add(job)
    bump_revision(session)
    result = _job_json(job)

return result
session.add(job) добавляет запись, при успешном выходе из with происходит автоматический commit.

bump_revision(session) обновляет ревизию, благодаря чему фронтенд через SSE узнает о новой загрузке.
3. Как будет выглядеть таблица в PostgreSQL
Условный пример batch_jobs.
archive_name	is_zip	status	total	uploaded	errors
documents.zip	true	uploading	100	45	0
report.pdf	false	done	1	1	0
photo.jpg	false	done	1	1	0
archive.zip	true	queued	null	0	0
files.zip	true	done	50	50	0
При этом у одиночного файла в meta будет, например, такая информация.
{
    "filename": "report.pdf",
    "size": 153600,
    "hash": "a8f52c...",
    "country": "Россия",
    "city": "Москва"
}
4. Что происходит с таблицей batch_files
Таблица	Архив	Одиночный файл
batch_jobs	Одна запись	Одна запись
batch_files	Запись для каждого файла архива	Ничего
Для одиночного файла вся информация уже лежит в batch_jobs.
5. Как это работает на фронтенде
По-прежнему вызываем одну ручку.
GET /upload/batch
Получаем общую историю загрузок и проверяем is_zip.
if (job.is_zip) {
    // Запрашиваем содержимое архива
    // GET /upload/batch/<job_id>
} else {
    // Вся информация уже есть
    console.log(job.meta);
}
При этом для одиночного файла job_id в ответе API будет хешем файла, а внутри PostgreSQL первичным ключом останется UUID.

Воркер выбирает только архивы с is_zip=True. Одиночные загрузки его никак не затрагивают.

И автоматическое удаление истории через 8 часов работает для обоих вариантов одинаково.

Так что да, структура уже реализована именно по твоей задумке. Дополнительные таблицы создавать не пришлось.

Так, а если в ручку передается форма с фронтенда большая там много данных или даже 2 формы может быть? то как красиво в ручке обработать это
Работа заняла 6 с
Я бы в твоём случае сделал так, чтобы фронтенд передавал файл и один JSON со всеми остальными параметрами, независимо от количества форм на странице.

Причём наш текущий код уже поддерживает такой вариант.
1. Как отправлять с фронтенда
Допустим, у тебя есть две формы.

Первая форма — информация о файле.
const fileInfo = {
    country: "Россия",
    city: "Москва",
    village: "Иваново",
    description: "Описание файла",
    tags: ["document", "report"]
};
Вторая форма — настройки обработки.
const settings = {
    after_save: true,
    check_duplicates: true,
    category: 123,
    priority: 2
};
Объединяем их и отправляем одним запросом.
const formData = new FormData();

formData.append("file", file);

formData.append("meta", JSON.stringify({
    file_info: fileInfo,
    settings: settings
}));

await axios.post("/upload", formData);
Таким образом, хоть у тебя будет 10 форм и 100 различных полей, на бэкенд придут всего две части multipart — file и meta.
2. Как красиво обработать это в resources.py
Внутри нашей ручки достаточно сделать следующее.
class Upload(Resource):

    def post(self):

        # Получаем файл
        file = request.files.get("file")

        # Получаем все данные форм
        meta = read_upload_meta()

        # Разделяем информацию по назначению
        file_info = meta.get("file_info", {})
        settings = meta.get("settings", {})

        # Получаем необходимые значения
        country = file_info.get("country")
        city = file_info.get("city")

        after_save = settings.get("after_save", False)
        category = settings.get("category")
Функция read_upload_meta() у нас уже существует в [api.py (line 69)](/Users/dmitry-dav/Projects/test3/file_service/batch_upload/api.py:69). Она разбирает JSON и возвращает обычный Python-словарь.

При этом сохраняются типы данных.
- true → True
- false → False
- 123 → int
- null → None
- массив → list
- объект → dict
3. Куда вынести проверки
Если полей будет много, я бы вынес проверку данных в отдельную функцию в server/utils.py, чтобы сама ручка оставалась небольшой.
from werkzeug.exceptions import BadRequest


def validate_upload_meta(meta):

    file_info = meta.get("file_info")
    settings = meta.get("settings", {})

    if not isinstance(file_info, dict):
        raise BadRequest("Отсутствует информация о файле")

    if not isinstance(settings, dict):
        raise BadRequest("Некорректные настройки")

    for field in ("country", "city"):
        value = file_info.get(field)

        if not isinstance(value, str) or not value.strip():
            raise BadRequest(f"Обязательное поле {field}")

    if type(settings.get("after_save", False)) is not bool:
        raise BadRequest("after_save должен быть boolean")

    return file_info, settings
Тогда в самой ручке всё будет компактно.
meta = read_upload_meta()

file_info, settings = validate_upload_meta(meta)
Если структура данных станет ещё сложнее, можно будет использовать Pydantic для описания и автоматической проверки полей.
4. Как это запишется в PostgreSQL
Передаём весь словарь в нашу существующую функцию.
history = record_single_upload(
    filename=filename,
    size=size,
    file_hash=file_hash,
    meta=meta
)
В колонке meta таблицы batch_jobs получится примерно такой JSON.
{
    "filename": "report.pdf",
    "size": 153600,
    "hash": "a8f52c...",
    "file_info": {
        "country": "Россия",
        "city": "Москва",
        "village": "Иваново",
        "description": "Описание файла",
        "tags": ["document", "report"]
    },
    "settings": {
        "after_save": true,
        "check_duplicates": true,
        "category": 123,
        "priority": 2
    }
}
Менять маппинг Job для этого вообще не потребуется.
5. А если данных действительно много?
Я посмотрел наши текущие ограничения.
Ограничение	Текущее значение
Количество частей multipart	32
max_form_memory_size в парсере	500 000 байт
Дополнительный запас к максимальному размеру файла на весь запрос	256 КиБ
Размер data.json внутри ZIP	2 МиБ
При передаче одного JSON ограничение количества частей практически перестаёт иметь значение. Но если сами метаданные будут занимать сотни килобайт или мегабайты, потребуется увеличить лимиты формы и общего запроса.
Я бы придерживался одного формата для обеих ручек.

Для одиночного файла POST /upload:
file     → непосредственно файл
meta     → JSON с дополнительными параметрами
Для архива POST /upload/batch:
archive  → ZIP-архив
meta     → JSON с дополнительными параметрами
В случае архива внутри ZIP по-прежнему лежит data.json с индивидуальной информацией о каждом файле, а в meta передаются общие настройки обработки всего архива.

Тогда у тебя будет единый подход к работе с параметрами для обеих ручек.

Пока ничего в файлах не менял.

у меня будет типо так, есть одна форма которая всегда приходит, это допустим в ручке вот загрузки одного файла
И другая форма должна как то проверяться в зависимости от того что флаг какой то придет
ТО есть если true то форму можно посмотреть и считать оттуда данные а если флаг false то и не надо проверять даже ничего
Тогда я бы разделил это на три отдельных поля внутри multipart/form-data, плюс сам файл.
Поле	Тип	Обязательное
file	Файл	Да
file_info	JSON	Да
after_save	Boolean в виде строки	Да
settings	JSON	Только если after_save=true
1. Как отправлять с фронтенда
const formData = new FormData();

formData.append("file", file);
formData.append("file_info", JSON.stringify(firstForm));
formData.append("after_save", String(afterSave));

if (afterSave) {
    formData.append("settings", JSON.stringify(secondForm));
}

await axios.post("/upload", formData);
2. Как это обработать в resources.py
Я бы сделал примерно так.
class Upload(Resource):

    def post(self):

        # Получаем файл
        file = request.files.get("file")

        # Первая форма обязательна всегда
        file_info = json.loads(request.form["file_info"])

        # Получаем флаг дополнительной обработки
        after_save = request.form.get("after_save", "false").lower() == "true"

        # По умолчанию вторая форма отсутствует
        settings = None

        # Читаем вторую форму только при включённом флаге
        if after_save:
            settings = json.loads(request.form["settings"])

        # Собираем общие метаданные
        meta = {
            "file_info": file_info,
            "after_save": after_save,
            "settings": settings
        }

        # Загружаем файл в S3
        file_hash = s3.upload_file(file.stream, file.filename)

        # Дополнительная обработка
        if after_save:
            process_file(file_hash, settings)

        # Записываем историю в PostgreSQL
        history = record_single_upload(
            filename=file.filename,
            size=size,
            file_hash=file_hash,
            meta=meta
        )

        return history, 200
Это пример основной логики, без существующих проверок размера, обработки исключений и валидации JSON.
3. Что будет происходить при разных значениях флага
Если after_save=false
{
    "file_info": {
        "country": "Россия",
        "city": "Москва"
    },
    "after_save": false,
    "settings": null
}
Вторая форма вообще не разбирается. Даже если фронтенд передаст в ней некорректный JSON, мы его проигнорируем.

Если after_save=true
{
    "file_info": {
        "country": "Россия",
        "city": "Москва"
    },
    "after_save": true,
    "settings": {
        "category": 123,
        "priority": 2
    }
}
Вторая форма становится обязательной. Если она отсутствует или содержит некорректные данные, нужно вернуть 400 ещё до загрузки файла в S3.
4. Как я бы организовал код
Чтобы не раздувать resources.py, вынес бы парсинг и валидацию обеих форм в отдельную функцию utils.py.

Тогда непосредственно в ручке останется буквально следующее.
file_info, after_save, settings = parse_upload_form(request.form)
И дальше спокойно работаешь с уже проверенными данными.

Ещё важный момент. Для архивов можно использовать точно такую же схему с флагом и второй формой. Сохранять их в Job.meta, а воркер уже будет получать настройки из PostgreSQL и решать, вызывать дополнительную функцию для каждого файла или нет.

Пока код не менял.
