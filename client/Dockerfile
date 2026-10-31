FROM python:3.10-slim

WORKDIR /app
ENV PYTHONPATH=/app

COPY ../datasets ./datasets
COPY common ./common
COPY client/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY client/src/ ./src/

CMD ["python", "-u", "src/main.py"]
