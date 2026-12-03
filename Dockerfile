FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY web ./web
RUN pip install --no-cache-dir -e ".[producer]"
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["uvicorn", "marketpulse.api:app", "--host", "0.0.0.0", "--port", "8000"]
