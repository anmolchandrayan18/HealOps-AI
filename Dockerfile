FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 tini \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /root/.streamlit \
    && printf '[server]\naddress = "0.0.0.0"\nport = "env:PORT"\nheadless = true\n' \
        > /root/.streamlit/config.toml

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["sh", "-c", "export PORT=\"${PORT:-8501}\"; exec python launcher.py"]
