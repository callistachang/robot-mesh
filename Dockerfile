# One image for the cloud, the robot and the user. compose.yaml picks which to run.
FROM python:3.12-slim
COPY --from=nats:2.15.4-alpine /usr/local/bin/nats-server /usr/local/bin/nats-server
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ENV PYTHONUNBUFFERED=1
COPY pyproject.toml .
COPY common/ common/
COPY cloud_service/ cloud_service/
COPY robot/ robot/
COPY user/ user/
COPY benchmarks/ benchmarks/
COPY tests/ tests/
