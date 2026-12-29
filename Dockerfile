# One Dockerfile for cloud, robot and user.
FROM python:3.12-slim
# Each program runs nats-server as a subprocess, so copy in the official binary.
COPY --from=nats:2.15.4-alpine /usr/local/bin/nats-server /usr/local/bin/nats-server
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Don't buffer stdout, so print() output isn't delayed when piped.
ENV PYTHONUNBUFFERED=1
COPY pyproject.toml .
COPY common/ common/
COPY cloud_service/ cloud_service/
COPY robot/ robot/
COPY user/ user/
COPY benchmarks/ benchmarks/
COPY tests/ tests/
