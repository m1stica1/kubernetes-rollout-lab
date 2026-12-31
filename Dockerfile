FROM python:3.12.16-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
ARG RELEASE=v1
COPY app.py scripts/continuous_load.py ./
COPY releases/${RELEASE}.json ./release.json
USER 10001:10001
EXPOSE 8080
CMD ["python", "app.py", "--host", "0.0.0.0"]
