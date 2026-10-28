FROM python:3-alpine

WORKDIR /app
ENV PYTHONPATH=/app

COPY common ./common
COPY gateway .

RUN pip install --no-cache-dir -r requirements.txt

ENTRYPOINT ["python3", "./src/main.py"]
