import pathlib, re, sys
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import lease

KEY = {"lease_id": {"S": "db-primary"}}


class FakeTable:
    def __init__(self, item=None, before_update=None):
        self.item, self.updates, self.before_update = item, [], before_update

    def get_item(self, **kw):
        return {"Item": dict(self.item)} if self.item else {}

    def _check(self, cond, v):
        assert cond, "unconditional write"
        if cond.startswith("attribute_not_exists("):
            ok = self.item is None
        else:
            ok = self.item is not None
            for name, ph in re.findall(r"(\w+) = (:\w+)", cond):
                ok = ok and self.item.get(name) == v[ph]
        if not ok:
            raise lease.ConditionFailed(cond)

    def update_item(self, **kw):
        if self.before_update:
            self.before_update(self), setattr(self, "before_update", None)
        v, expr = kw["ExpressionAttributeValues"], kw["UpdateExpression"]
        self.updates.append(kw)
        self._check(kw.get("ConditionExpression"), v)
        item = dict(self.item or {})
        for name, ph in re.findall(r"(\w+) = (:\w+)", expr.split(" ADD ")[0]):
            item[name] = v[ph]
        for name, ph in re.findall(r"ADD (\w+) (:\w+)", expr):
            item[name] = {"N": str(int(item.get(name, {"N": "0"})["N"]) + int(v[ph]["N"]))}
        self.item = item

    def put_item(self, **kw):
        self.item = {k: x for k, x in kw["Item"].items() if k != "lease_id"}


def item(holder, epoch, expires):
    return {"holder": {"S": holder}, "epoch": {"N": str(epoch)}, "expires_at": {"N": str(expires)}}


def take(t, holder="B", wait=0):
    return lease.takeover(t, KEY, holder, 15, 2, wait, now=lambda: 100.0, sleep=lambda s: None)


def test_takeover_of_expired_lease_increments_epoch():
    t = FakeTable(item("A", 4, 90))
    got = take(t)
    assert (got["holder"], got["epoch"], got["previous_holder"]) == ("B", 5, "A")
    assert t.item["holder"] == {"S": "B"} and t.item["expires_at"] == {"N": "115"}


def test_takeover_refuses_unexpired_lease():
    t = FakeTable(item("A", 4, 99))  # 99 + 2 > 100
    with pytest.raises(lease.ConditionFailed):
        take(t)
    assert t.updates == [] and t.item["holder"] == {"S": "A"}


def test_takeover_by_current_holder_changes_nothing():
    t = FakeTable(item("B", 5, 500))
    assert take(t)["epoch"] == 5 and t.updates == []


def test_takeover_of_missing_item_starts_at_epoch_1():
    t = FakeTable()
    got = take(t)
    assert got["epoch"] == 1 and got["previous_holder"] is None
    assert t.item["epoch"] == {"N": "1"}


def test_takeover_renewal_during_takeover_fails_and_keeps_holder():
    # A renews between our read and our write: the conditional write must fail.
    t = FakeTable(item("A", 4, 90), before_update=lambda s: s.item.update(expires_at={"N": "200"}))
    with pytest.raises(lease.ConditionFailed):
        take(t)
    assert t.item["holder"] == {"S": "A"} and t.item["epoch"] == {"N": "4"}


def test_takeover_retries_after_lost_race_when_lease_expires_again():
    t = FakeTable(item("A", 4, 90), before_update=lambda s: s.item.update(expires_at={"N": "91"}))
    got = take(t, wait=5)  # A's renewal to 91 is still expired at 100; the retry wins
    assert (got["epoch"], got["previous_holder"]) == (5, "A")


def test_realign_sets_epoch_only_when_current_matches():
    t = FakeTable(item("B", 2, 0))
    assert lease.realign(t, KEY, "B", 2, 4)["epoch"] == 4 and t.item["epoch"] == {"N": "4"}
    with pytest.raises(lease.ConditionFailed):
        lease.realign(t, KEY, "B", 2, 9)
    with pytest.raises(ValueError):
        lease.realign(t, KEY, "B", 4, 4)


def test_realign_requires_matching_holder():
    t = FakeTable(item("A", 2, 0))
    with pytest.raises(lease.ConditionFailed):
        lease.realign(t, KEY, "B", 2, 4)
    assert t.item["epoch"] == {"N": "2"}


def test_drill_recreate_refuses_real_aws():
    for endpoint in ("", "https://dynamodb.ap-northeast-2.amazonaws.com"):
        with pytest.raises(ValueError):
            lease.drill_recreate(FakeTable(), KEY, "A", 1, endpoint)
