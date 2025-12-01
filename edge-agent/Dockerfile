FROM python:3.11-slim-bookworm

WORKDIR /app

RUN true

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ./app ./app

EXPOSE 8080

CMD ["python", "app/main.py"]
