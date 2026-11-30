import pytest
from jammy_common.config import ConfigError
from operator_dashboard.auth import BasicAuth


@pytest.mark.parametrize("contents", ["{}", "[1]", "invalid JSON", '{"name":""}', '{"a:b":"p"}'])
def test_invalid_user_file(tmp_path, contents):
    file = tmp_path / "users.json"
    file.write_text(contents)
    with pytest.raises(ConfigError, match="DASHBOARD_USERS_FILE"):
        BasicAuth.from_file(str(file))
