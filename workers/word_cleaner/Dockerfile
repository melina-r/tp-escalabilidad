FROM python:3-alpine

WORKDIR /app
ENV PYTHONPATH=/app

COPY common ./common
COPY workers/requirements.txt .
COPY workers/word_cleaner .

RUN pip install --no-cache-dir -r requirements.txt
RUN python -m nltk.downloader stopwords

ENTRYPOINT ["python3", "./src/main.py"]

