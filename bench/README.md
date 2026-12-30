# Startup benchmark

Run from the repository root:

```bash
python bench/startup.py
```

The startup benchmark compares configuration and client initialization phases.
The upstream capacity benchmark is intentionally not included yet: its instrumentation
expects fallback-token routes and WZGram hooks that are not present in this fork.
