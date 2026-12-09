FROM python:3.9-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY connector.py app.py app2.py ./

USER 65532:65532
CMD ["python", "app2.py"]
