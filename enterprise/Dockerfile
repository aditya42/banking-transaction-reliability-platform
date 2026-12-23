FROM python:3.12-slim
WORKDIR /bank
COPY enterprise/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY index.html ledger.py ./
COPY enterprise/api.py enterprise/store.py enterprise/worker.py enterprise/projector.py enterprise/verify.py enterprise/*.sql enterprise/*.proto ./
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. bank.proto
USER 10001
CMD ["uvicorn","api:app","--host","0.0.0.0","--port","8080"]
