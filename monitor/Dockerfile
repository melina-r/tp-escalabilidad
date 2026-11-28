FROM python:3.11-alpine
RUN apk update && apk add docker
COPY src /src
WORKDIR /src
CMD ["python3", "-u", "main.py"]