FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY backend_nodes/mock_node.py .
CMD ["uvicorn", "mock_node:app", "--host", "0.0.0.0", "--port", "8001"]
