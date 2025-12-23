# grader-scanner

QR code scanner application for GradeChef that processes exam images with QR codes and uploads them to Cloudflare R2 storage with organized folder structures.

## Repository & Workflow

- **GitHub**: [nelson-gradechef/grader-scanner](https://github.com/nelson-gradechef/grader-scanner)
- **Clone**: `git clone git@github.com:nelson-gradechef/grader-scanner.git`

### Branch Strategy
- `master`: Production-ready code (stable releases)
- `staging`: Pre-production testing environment
- `develop`: Active development (default branch for new features)

### Development Workflow
1. **Feature Development**: Create feature branch from `develop`
   ```powershell
   git checkout develop
   git pull origin develop
   git checkout -b feature/your-feature-name
   ```

2. **Pull Request Flow**:
   - Feature branch → `develop` (for development integration)
   - `develop` → `staging` (for testing/QA)
   - `staging` → `master` (for production release)

3. **Requirements for Merging**:
   - ✅ All tests must pass
   - ✅ Code review approval required
   - ✅ Branch must be up-to-date
   - ✅ No merge conflicts

## Features

- **QR Code Processing**: Detects QR codes containing JSON with `exam_id` and `student_id`
- **Automated File Organization**: Creates folder structure `<exam_id>/<student_id>/` locally and in R2
- **Cloudflare R2 Integration**: Uploads processed files with timeout handling
- **Real-time Monitoring**: Watches input folder for new files using watchdog
- **Comprehensive Logging**: Step-by-step processing logs for debugging and monitoring
- **Error Handling**: Moves problematic files to error folder with detailed logging
- **Production Ready**: Environment-based configuration, proper dependency management

## Project Structure

```
grader-scanner/
├── .env.example              # Environment configuration template
├── .gitignore               # Git ignore patterns
├── README.md                # This file
├── pyproject.toml           # Project configuration and dependencies
├── .github/
│   ├── workflows/
│   │   └── test.yml         # GitHub Actions CI/CD
│   └── pull_request_template.md
├── src/
│   └── grader_scanner/
│       ├── __init__.py      # Package initialization
│       ├── __main__.py      # Entry point for python -m grader_scanner
│       ├── app.py           # Main application and watchdog setup
│       ├── processor.py     # Core QR file processing logic
│       ├── image_utils.py   # Image reading, QR decoding, cropping
│       ├── analytics.py     # Analytics file handling
│       ├── s3_utils.py     # R2 upload utilities
│       ├── logging_utils.py # Logging configuration
│       └── qr_utils.py     # QR data parsing utilities
└── tests/
    ├── test_regression.py   # Regression tests
    └── test_smoke.py       # Basic smoke tests
```

## Development Setup

```powershell
# Clone and setup for development
git clone git@github.com:nelson-gradechef/grader-scanner.git
cd grader-scanner

# Switch to develop branch (main development branch)
git checkout develop

# Create virtual environment and install
uv venv
.\.venv\Scripts\Activate.ps1
uv sync --all-extras

# Create your .env file
cp .env.example .env
# Edit .env with your configuration
```

## Environment Configuration

Create a `.env` file in the project root with:

```env
# Local folder configuration
BASE_FOLDER=D:\GradeChef\PyhtonApp

# Cloudflare R2 Configuration
R2_ACCESS_KEY_ID=your_r2_access_key_id
R2_SECRET_ACCESS_KEY=your_r2_secret_access_key
R2_ENDPOINT=https://your_account_id.r2.cloudflarestorage.com
R2_BUCKET=your_r2_bucket_name
```

## Usage

Run the scanner:
```powershell
# Using uv
uv run grader-scanner

# Or if installed
grader-scanner

# Or as a module
python -m grader_scanner
```

The app will:
1. Monitor the `input/` folder for new image files
2. Detect and parse QR codes for exam_id and student_id
3. Crop images below the QR code
4. Move files to `output/<exam_id>/<student_id>/filename_sequence.ext`
5. Upload to R2 at `<exam_id>/<student_id>/filename_sequence.ext`
6. Log all processing steps

## Quality Assurance

Before submitting PRs, run all quality checks:

```powershell
# Run all tests
uv run pytest

# Check code formatting
uv run ruff check src/ tests/
uv run ruff format src/ tests/

# Type checking
uv run mypy src/

# Run all checks together
uv run pytest && uv run ruff check src/ tests/ && uv run mypy src/
```

## Testing

Run the regression tests:
```powershell
# Run all tests
uv run pytest

# Run with verbose output
uv run pytest -v

# Run with coverage
uv run pytest --cov=src/grader_scanner

# Run specific test file
uv run pytest tests/test_regression.py
```

## QR Code Format

The application expects QR codes containing JSON:

```json
{
  "exam_id": "b7e2a1c4-9d8f-4b2e-8c1a-3f5d2e6a1b2c",
  "student_id": "f3c9e2b1-7a6d-4e5f-9c2b-1a2b3c4d5e6f"
}
```

## Contributing Workflow

### 1. Create Feature Branch
```powershell
git checkout develop
git pull origin develop
git checkout -b feature/your-feature-name
```

### 2. Develop and Test
```powershell
# Make your changes
# Write/update tests
uv run pytest
uv run ruff check src/ tests/
uv run mypy src/
```

### 3. Submit Pull Request
```powershell
git push origin feature/your-feature-name
# Create PR on GitHub: feature-branch → develop
```

### 4. Code Review Process
- Automated tests must pass
- At least one reviewer approval required
- Address any review feedback
- Squash and merge after approval

## Release Process

### Development to Staging
1. Create PR: `develop` → `staging`
2. Automated tests run
3. Manual testing in staging environment
4. Merge after validation

### Staging to Production
1. Create PR: `staging` → `master`
2. Final review and approval
3. Production deployment
4. Tag release version

## Automated Testing

GitHub Actions automatically run on all PRs and pushes:
- **Unit Tests**: Full test suite with coverage reporting
- **Linting**: Code style and quality checks with ruff
- **Type Checking**: Static type analysis with mypy
- **Multi-Python**: Tests on Python 3.10, 3.11, 3.12

## Development Tools

This project uses modern Python development tools:
- **[uv](https://github.com/astral-sh/uv)**: Fast package management and virtual environments
- **[ruff](https://github.com/astral-sh/ruff)**: Fast Python linter and formatter
- **[mypy](https://mypy.readthedocs.io/)**: Static type checking
- **[pytest](https://pytest.org/)**: Testing framework with coverage