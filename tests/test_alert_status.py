import pytest
import yaml

from scripts import check_alert_rules as status


@pytest.mark.parametrize("change", ["none", "missing", "renamed", "duplicate"])
def test_alert_status(monkeypatch, change):
    groups = yaml.safe_load(status.RULE_FILE.read_text())["groups"]
    for group in groups:
        group["rules"] = [{"name": rule["alert"]} for rule in group["rules"]]
    rules = groups[0]["rules"]
    if change == "missing":
        rules.pop()
    elif change == "renamed":
        rules[0]["name"] = "WrongName"
    elif change == "duplicate":
        rules.append(rules[0])
    groups.append({"name": "other", "rules": [{"name": "IgnoreMe"}]})
    monkeypatch.setattr(status, "fetch", lambda _: {"groups": groups, "alerts": []})
    if change == "none":
        status.main()
    else:
        with pytest.raises(RuntimeError, match="Rule mismatch"):
            status.main()
