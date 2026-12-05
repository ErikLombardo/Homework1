FROM python:3.11-slim

WORKDIR /app

COPY portfolio-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto ./proto
RUN python -m grpc_tools.protoc \
    -I./proto \
    --python_out=. \
    --grpc_python_out=. \
    ./proto/portfolio.proto

COPY portfolio-service/main.py .

EXPOSE 8000 50051

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]