
### Security
  - A note on security: for data ingestion, the destination comes from the deploy
    config (HILTOP_INGEST_DIR), never from the agent which only supplies **table +
    records**. A prompt injection can write batches but can't redirect them any-
    where. Table names sanitized against path traversal -- limited to alphanumerics


 ```yaml
   # docker-compose.yml (dev / local against a mock or local LLM)
   environment:
     HILTOP_LLM_BASE_URL: http://host.docker.internal:11434/v1
     HILTOP_LLM_API_KEY: sk-local
     HILTOP_LLM_MODEL: my_super_smart_model
 ```


