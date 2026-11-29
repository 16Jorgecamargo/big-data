import pandas as pd

from warehouse.validate import compare


def test_compare_tolerates_float_noise():
    ok, _ = compare(pd.DataFrame({"uf": ["PR"], "v": [1.0000000001]}), pd.DataFrame({"UF": ["PR"], "v": [1.0]}))
    assert ok


def test_compare_detects_row_diff():
    ok, why = compare(pd.DataFrame({"uf": ["PR", "SC"]}), pd.DataFrame({"uf": ["PR"]}))
    assert not ok and "linhas" in why


def test_compare_null_equals_null():
    a = pd.DataFrame({"uf": ["PR", "SC"], "v": [None, 2.0]}, dtype=object)
    b = pd.DataFrame({"uf": ["SC", "PR"], "v": [2.0, None]}, dtype=object)
    assert compare(a, b)[0]
    assert not compare(a, pd.DataFrame({"uf": ["PR", "SC"], "v": [0.0, 2.0]}))[0]
