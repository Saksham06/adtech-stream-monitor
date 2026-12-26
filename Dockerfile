FROM python:3.12-slim
WORKDIR /lab
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./
ENV HOME=/tmp PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 HF_HUB_DISABLE_XET=1 OMP_NUM_THREADS=2
RUN useradd -u 10001 -m lab
USER 10001
CMD ["sh","-c","python -m unittest -v && python run.py"]
