FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# 用 Flask 内置服务器即可满足演练场景；如需 gunicorn 可自行替换
CMD ["python", "-m", "flask", "--app", "app.web", "run", "--host", "0.0.0.0", "--port", "8000"]
