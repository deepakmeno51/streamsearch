# UNTESTED: written without access to Docker. EXTRAS selects optional backends (see docs/alternative-stack.md).
FROM python:3.12-slim
ARG EXTRAS=ml,agent,connectors
WORKDIR /app
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[${EXTRAS}]"
ENV DATABASE_URL=sqlite:////data/streamsearch.db HF_HOME=/data/hf
VOLUME /data
EXPOSE 8000
CMD ["uvicorn", "streamsearch.api.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
