FROM python:3.13-slim
WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p logs output

CMD ["python", "pipeline/ecommerce_pipeline.py"]