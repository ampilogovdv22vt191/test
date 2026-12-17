FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

RUN groupadd -g 10001 app && useradd -u 10001 -g app app \
    && install -d -o app -g app /batch-work

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt 'smbprotocol>=1.15,<2'

COPY batch_upload/ ./batch_upload/
COPY gunicorn.conf.py .
COPY demo/web.py demo/samba_writer.py ./demo/
COPY demo/static/ ./demo/static/

USER app
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s \
    CMD ["python", "-c", "from urllib.request import urlopen; urlopen('http://127.0.0.1:5000/health', timeout=2).close()"]
CMD ["gunicorn", "--config", "gunicorn.conf.py", "demo.web:app"]
