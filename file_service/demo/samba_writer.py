import errno
from hashlib import sha256
from io import BytesIO
import ntpath
import os
import time
from uuid import uuid4

import smbclient

from batch_upload.storage import CHUNK_SIZE


ROOT = os.environ["DEMO_SMB_ROOT"].replace("/", "\\").rstrip("\\")
OPTIONS = {
    "username": os.environ["DEMO_SMB_USERNAME"],
    "password": os.environ["DEMO_SMB_PASSWORD"],
    "connection_timeout": 5,
}
DELAY = float(os.environ.get("DEMO_FILE_DELAY_SECONDS", "1.4"))


def save_to_samba(file: BytesIO) -> str:
    """Записывает файл по SMB и возвращает SHA-256 в шестнадцатеричном виде.

    Хеш считает по тем же блокам, которые пишет в хранилище. Возвращает
    его после закрытия и успешного переименования временного файла.
    """

    file.seek(0)
    # Задержка помогает увидеть прогресс и отмену на стенде.
    time.sleep(DELAY)
    target = ntpath.join(ROOT, *file.name.split("/"))
    parent = ntpath.dirname(target)
    if parent.rstrip("\\") != ROOT:
        smbclient.makedirs(parent, exist_ok=True, **OPTIONS)
    temporary = ntpath.join(parent, f".demo-{uuid4().hex}.part")
    digest = sha256()
    created = False
    try:
        with smbclient.open_file(temporary, "xb", **OPTIONS) as out:
            created = True
            while chunk := file.read(CHUNK_SIZE):
                out.write(chunk)
                digest.update(chunk)
        smbclient.rename(temporary, target, **OPTIONS)
        created = False
    except OSError as exc:
        if exc.errno == errno.EEXIST:
            raise FileExistsError(target) from exc
        raise
    finally:
        if created:
            try:
                smbclient.remove(temporary, **OPTIONS)
            except OSError as exc:
                if exc.errno != errno.ENOENT:
                    raise
    return digest.hexdigest()
