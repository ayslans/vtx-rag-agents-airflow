import pytest
from pydantic import ValidationError

from infrastructure.config import Settings


@pytest.mark.parametrize("key", ["", "sk-proj-replace-me"])
def test_settings_refuse_missing_or_placeholder_openai_key(key: str) -> None:
    with pytest.raises(ValidationError, match="OPENAI_API_KEY"):
        Settings(_env_file=None, openai_api_key=key)


def test_settings_accept_real_key() -> None:
    assert Settings(_env_file=None, openai_api_key="sk-real").openai_api_key == "sk-real"
