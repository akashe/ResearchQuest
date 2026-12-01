# Image for the scheduled graph updater. Built from the repo root:
#   docker compose --profile update build updater
FROM python:3.12-slim
WORKDIR /app
COPY build_graph/requirements-updater.txt .
RUN pip install --no-cache-dir -r requirements-updater.txt
COPY topic_subgraph.py .
COPY build_graph/updater ./updater
ENV PYTHONUNBUFFERED=1 UPDATER_STATE_PATH=/state/updater_state.json
ENTRYPOINT ["python", "-m"]
CMD ["updater.update_graph"]
