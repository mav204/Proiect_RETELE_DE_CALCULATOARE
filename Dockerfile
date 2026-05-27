FROM python:3.12-alpine

WORKDIR /app

COPY protocol.py .
COPY server.py .

EXPOSE 8765

CMD ["python", "server.py", "0.0.0.0", "8415"]
