FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY traffic_simulator.py .
COPY data/ /data/

ENTRYPOINT ["python", "-u", "traffic_simulator.py"]

CMD ["--streets-file", "/data/Tehran_Streets_By_District.csv", "--interval", "0.2", "--count", "0", "--bad-rate", "0.10", "--duplicate-rate", "0.03", "--late-rate", "0.02", "--late-min-delay", "60", "--late-max-delay", "600", "--host", "0.0.0.0", "--port", "9000"]