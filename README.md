# analytics-pipeline

Real-time analytics data processing pipeline

## Tech Stack
- **Language**: python
- **Team**: data
- **Platform**: Walmart Global K8s

## Quick Start
```bash
docker build -t analytics-pipeline:latest .
docker run -p 8080:8080 analytics-pipeline:latest
curl http://localhost:8080/health
```

## API Endpoints
| Method | Path | Description |
|--------|------|-------------|
| GET | /health | Health check |
| GET | /ready | Readiness probe |
| GET | /metrics | Prometheus metrics |
# PR 2 - 2026-04-15T18:49:34
