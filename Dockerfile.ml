FROM python:3.12-slim
WORKDIR /app
COPY workers/ workers/
RUN pip install --no-cache-dir torch torchvision --index-url https://download.pytorch.org/whl/cpu
RUN find workers/ -name "requirements.txt" -exec pip install --no-cache-dir -r {} \;
