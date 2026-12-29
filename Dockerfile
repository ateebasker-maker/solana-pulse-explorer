FROM python:3.12-slim
WORKDIR /app
COPY server.py ./
COPY static ./static
ENV HOST=0.0.0.0 DB=/data/sol.db TRUST_PROXY=1
RUN useradd -r app && mkdir /data && chown app /data
USER app
EXPOSE 8000
CMD ["python3","server.py"]
