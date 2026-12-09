FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY container_app.py .
USER 10001
CMD ["python", "-u", "container_app.py"]
