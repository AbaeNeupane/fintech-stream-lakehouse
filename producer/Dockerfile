FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas.py generator.py ./

ENTRYPOINT ["python", "generator.py"]
CMD ["--bootstrap", "kafka:29092", "--rate", "50", "--fault-rate", "0.05"]
