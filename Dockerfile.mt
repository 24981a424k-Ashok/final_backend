FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir ctranslate2==4.9.5 sentencepiece==0.2.3 indic-nlp-library==0.92
WORKDIR /app
COPY src/utils/indic_codes.py src/utils/mt_quality.py src/utils/
COPY mt_worker.py .
USER 65534
CMD ["python", "-B", "mt_worker.py"]
