# Publish to GitHub

1. Unzip the archive and open a terminal in `marketpulse-real-time-risk-engine`.
2. Run `python -m pip install -e ".[all]"`, `make test`, `make lint`.
3. Check `.gitignore` and verify no `.env` file or credentials were staged.
4. Create an **empty** repository, e.g. `marketpulse-real-time-risk-engine`.
5. Publish:

```bash
git init
git add .
git commit -m "feat: marketpulse streaming analytics prototype"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/marketpulse-real-time-risk-engine.git
git push -u origin main
```

The project includes GitHub Actions workflows for Python correctness and an
**opt-in** Docker integration smoke test. First Docker runs may need
compatibility fixes based on the action log; do not mark the distributed stack
as passed unless the workflow actually succeeds.

Optional: use the GitHub connector in ChatGPT to work directly with a connected
repository, subject to connected app capabilities and permissions.
