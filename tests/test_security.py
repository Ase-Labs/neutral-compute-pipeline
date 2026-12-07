from concurrent.futures import ThreadPoolExecutor

from neutral_pipeline.security import ensure_auth_key


def test_auth_key_creation_is_atomic(tmp_path):
    path = tmp_path / "auth.key"
    with ThreadPoolExecutor(max_workers=8) as pool:
        keys = list(pool.map(lambda _: ensure_auth_key(path), range(32)))
    assert len(set(keys)) == 1
    assert len(keys[0]) == 32
