# Publish this repository

1. Extract the ZIP, review the source, and run `python scripts/verify_local.py`.
2. **Never commit `.env`**, private key files, generated `.sentinel/` data, Terraform state or confidential examples.
3. Add your own GitHub account/repository URL and replace the generic OpenLineage `PRODUCER` URL in `src/sentinel_platform/lineage.py` only when you know the real permanent URL.
4. Create an empty repository named `sentinel-self-service-data-platform` on GitHub, then from this directory:

```bash
git init
git add .
git commit -m "Build self-service data platform and reliability control plane"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/sentinel-self-service-data-platform.git
git push -u origin main
```

5. Inspect the GitHub Actions local test matrix and optionally run **Docker API-worker-scheduler integration** using Actions → Run workflow. If any integration test fails, fix it and rerun; do not imply the service was verified merely because GitHub Actions exists.
6. Optional AWS Terraform work must be initiated separately using your own account and cost controls.

A good portfolio README should include the architecture decision records, a reproducible demo GIF/video, evidence of one worker-lease recovery, and a clear limitations section. Do not add unverified benchmark claims to badges or resume bullets.
