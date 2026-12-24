# The chat's sandbox: Python with what spreadsheets need. No internet, so everything is installed here.
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pandas==2.3.3 openpyxl==3.1.5
WORKDIR /workspace
# An init, so ended commands do not stay as zombies.
ENTRYPOINT ["tini", "--"]
CMD ["sleep", "infinity"]
