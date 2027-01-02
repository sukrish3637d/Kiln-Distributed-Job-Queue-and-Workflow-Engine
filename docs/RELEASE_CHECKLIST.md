# Kiln `v1.0.0` & `kiln-sdk` Release Checklist

Run this checklist after final code review and green CI on `main`. All commands assume **Windows PowerShell 5.1+** from the repository root (`d:\projects\Kiln-Distributed-Job-Queue-and-Workflow-Engine`).

---

## 1. Pre-Release Sanity Gate

Confirm `main` is up to date, CI is green, locks match, and no unintended files exist:

```powershell
git status -s
uv lock --check
uv run --no-sync python scripts/sync_sdk_proto.py --check
uv run --no-sync python scripts/check_org_id_scoping.py
uv run ruff check .
uv run mypy kiln sdk/kiln_sdk
uv build --no-sources --clear sdk
uv publish --publish-url https://test.pypi.org/legacy/ --dry-run sdk/dist/*
```

*(Never commit tokens into git, `.env`, or workflow YAML.)*

---

## 2. Publish `kiln-sdk` to TestPyPI

Choose **Option A** (interactive local token) or **Option B** (GitHub Actions OIDC Trusted Publishing):

### Option A: Local Upload via `Read-Host -AsSecureString` (Token Never Echoed to History)

1. Generate a scoped TestPyPI API token at `https://test.pypi.org/manage/account/token/`.
2. Build fresh artifacts and upload without saving the token in shell history:

```powershell
uv build --no-sources --clear sdk
$sec = Read-Host "TestPyPI token" -AsSecureString
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($sec)
try {
    $env:UV_PUBLISH_TOKEN = [Runtime.InteropServices.Marshal]::PtrToStringAuto($ptr)
    uv publish --publish-url https://test.pypi.org/legacy/ sdk/dist/*
} finally {
    $env:UV_PUBLISH_TOKEN = $null
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
}
```

### Option B: GitHub Actions Trusted Publishing (Recommended)

1. Register a Pending Publisher on `https://test.pypi.org/manage/account/publishing/`:
   - Project name: `kiln-sdk`
   - Owner / Repository: your GitHub owner and repository
   - Workflow name: `release-sdk.yml`
   - Environment: `testpypi`
   *(Repeat on `https://pypi.org/manage/account/publishing/` with environment `pypi` when ready for production PyPI.)*
2. Dispatch [`.github/workflows/release-sdk.yml`](../.github/workflows/release-sdk.yml) from GitHub Actions with `target = testpypi` (or push tag `sdk-v0.3.0` for `pypi`).

---

## 3. Clean-Venv TestPyPI Install Smoke Test

Verify `kiln-sdk==0.3.0` installs cleanly in an isolated virtual environment outside the repo:

```powershell
$tmpVenv = Join-Path $env:TEMP "kiln-sdk-smoke"
if (Test-Path $tmpVenv) { Remove-Item -Recurse -Force $tmpVenv }
uv venv $tmpVenv --python 3.12
uv pip install --python "$tmpVenv\Scripts\python.exe" `
  --default-index https://pypi.org/simple/ `
  --extra-index-url https://test.pypi.org/simple/ `
  kiln-sdk==0.3.0
& "$tmpVenv\Scripts\python.exe" -c "import kiln_sdk; from kiln_sdk import Client, Worker, Permanent, Retry, KilnAPIError; print('Installed OK:', kiln_sdk.__version__)"
Remove-Item -Recurse -Force $tmpVenv
```

---

## 4. Post-Publish Follow-Up (`kilnctl`)

Once `kiln-sdk` is published to TestPyPI/PyPI, switch [`kiln/cli/__init__.py`](../kiln/cli/__init__.py) off the temporary repo `sys.path` hook and add `"kiln-sdk>=0.3.0"` directly to root `pyproject.toml` dependencies (`uv lock && uv sync`) in a follow-up commit so installed `kiln` / `kilnctl` wheels resolve `kiln-sdk` purely via standard packaging metadata.

---

## 5. Commit, Tag `v1.0.0`, and Create GitHub Release

```powershell
git add -A
git status -s
git commit -m "chore(release): prepare Kiln v1.0.0 and kiln-sdk v0.3.0"
git push origin main

git tag -a v1.0.0 -m "Kiln v1.0.0"
git push origin v1.0.0
```

Optionally trigger `release-sdk.yml` on tag:

```powershell
git tag -a sdk-v0.3.0 -m "kiln-sdk v0.3.0"
git push origin sdk-v0.3.0
```

Create a GitHub Release for tag `v1.0.0` referencing [`CHANGELOG.md`](../CHANGELOG.md).
