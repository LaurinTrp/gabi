FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gabi_fetchers ./gabi_fetchers

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "gabi_fetchers"]
CMD ["iris"]
