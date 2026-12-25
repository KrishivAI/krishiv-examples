# SPDX-License-Identifier: Apache-2.0
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY gen_data.py report.py job.py check.py ./
RUN useradd --create-home job && mkdir data out && chown job data out
USER job
ENTRYPOINT ["python", "job.py"]
