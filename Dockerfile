FROM python:3.9-slim

RUN apt-get update && apt-get install -y ffmpeg && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir yt-dlp psutil flask streamlink

COPY app.py /app.py

EXPOSE 7860
CMD ["python", "/app.py"]