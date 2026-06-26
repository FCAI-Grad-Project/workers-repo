FROM python:3.12-slim AS base
WORKDIR /app
RUN pip install --no-cache-dir torch torchvision \
  --index-url https://download.pytorch.org/whl/cpu
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# --- dev: no baked models; they download once into mounted cache volumes ---
FROM base AS dev
COPY . .
CMD ["python", "-u", "consumer.py"]

# --- prod: models baked into the image (self-contained, no runtime download) ---
FROM base AS prod
# Detoxify checkpoint (hosted on GitHub — not rate limited)
RUN python -c "from detoxify import Detoxify; Detoxify('multilingual')"
# NSFW classifier (HuggingFace Hub — token avoids anonymous throttling).
# Token comes in as a BuildKit secret, so it never lands in git or image layers.
RUN --mount=type=secret,id=hf_token \
  HF_TOKEN="$(cat /run/secrets/hf_token)" \
  python -c "from transformers import pipeline; pipeline('image-classification', model='Falconsai/nsfw_image_detection')"
COPY . .
CMD ["python", "-u", "consumer.py"]
