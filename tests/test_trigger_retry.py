from pathlib import Path
import re
import time

import pytest

from azure_functions_db.trigger.retry import RetryPolicy


class TestRetryPolicy:
    def test_defaults(self) -> None:
        policy = RetryPolicy()
        assert policy.max_retries == 3
        assert policy.base_delay_seconds == 1.0
        assert policy.max_delay_seconds == 60.0
        assert policy.exponential_base == 2.0

    def test_delay_for_attempt_zero(self) -> None:
        policy = RetryPolicy()
        assert policy.delay_for_attempt(0) == 1.0

    def test_delay_exponential_growth(self) -> None:
        policy = RetryPolicy(base_delay_seconds=1.0, exponential_base=2.0)
        assert policy.delay_for_attempt(0) == 1.0
        assert policy.delay_for_attempt(1) == 2.0
        assert policy.delay_for_attempt(2) == 4.0
        assert policy.delay_for_attempt(3) == 8.0

    def test_delay_capped_at_max(self) -> None:
        policy = RetryPolicy(base_delay_seconds=1.0, max_delay_seconds=5.0, exponential_base=2.0)
        assert policy.delay_for_attempt(10) == 5.0

    def test_custom_values(self) -> None:
        policy = RetryPolicy(
            max_retries=5,
            base_delay_seconds=0.5,
            max_delay_seconds=30.0,
            exponential_base=3.0,
        )
        assert policy.max_retries == 5
        assert policy.delay_for_attempt(0) == 0.5
        assert policy.delay_for_attempt(1) == 1.5

    def test_negative_max_retries_raises(self) -> None:
        with pytest.raises(ValueError, match="max_retries must be non-negative"):
            RetryPolicy(max_retries=-1)

    def test_zero_base_delay_raises(self) -> None:
        with pytest.raises(ValueError, match="base_delay_seconds must be positive"):
            RetryPolicy(base_delay_seconds=0)

    def test_max_less_than_base_raises(self) -> None:
        with pytest.raises(ValueError, match="max_delay_seconds must be >= base_delay_seconds"):
            RetryPolicy(base_delay_seconds=10.0, max_delay_seconds=5.0)

    def test_exponential_base_less_than_one_raises(self) -> None:
        with pytest.raises(ValueError, match="exponential_base must be >= 1"):
            RetryPolicy(exponential_base=0.5)

    def test_frozen(self) -> None:
        policy = RetryPolicy()
        with pytest.raises(AttributeError):
            policy.max_retries = 10  # type: ignore[misc]


def test_documented_backoff_example_runs_without_sleeping(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Execute the user guide's calculation, not a second implementation."""
    docs = Path(__file__).resolve().parents[1] / "docs"
    guide = docs / "03-semantics.md"
    heading = "### 8.2 Calculate backoff without sleeping"
    guide_text = guide.read_text()
    assert heading in guide_text
    section = guide_text.split(heading, 1)[1]
    section = section.split("\n## 9.", 1)[0]
    blocks = re.findall(r"```python\n(.*?)```", section, re.S)
    assert len(blocks) == 1

    def unexpected_sleep(seconds: float) -> None:
        pytest.fail(f"the calculation must not sleep ({seconds}s)")

    monkeypatch.setattr(time, "sleep", unexpected_sleep)
    exec(compile(blocks[0], str(guide), "exec"), {})
    expected = [
        "Maximum handler attempts: 5",
        "Retry 1: 1.0 seconds",
        "Retry 2: 2.0 seconds",
        "Retry 3: 4.0 seconds",
        "Retry 4: 4.0 seconds",
        "Invalid policy: max_delay_seconds must be >= base_delay_seconds",
    ]
    assert capsys.readouterr().out.splitlines() == expected
    output = re.findall(r"```text\n(.*?)```", section, re.S)
    assert len(output) == 1
    assert output[0].splitlines() == expected
    trigger_guide = (docs / "examples" / "trigger.md").read_text()
    assert "../03-semantics.md#82-calculate-backoff-without-sleeping" in trigger_guide
