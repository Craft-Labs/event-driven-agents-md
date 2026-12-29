FROM python:3.12-slim
WORKDIR /app
COPY orders_service ./orders_service
RUN useradd --uid 10001 --no-create-home app
USER 10001
ENV PYTHONUNBUFFERED=1 PORT=8080
EXPOSE 8080
CMD ["python", "-m", "orders_service.server"]
