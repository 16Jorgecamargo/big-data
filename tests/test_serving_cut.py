from spark.serving_cut import stratified_sample


def _fact(spark, rows):
    return spark.createDataFrame(rows, "id string, uf string")


def test_sample_keeps_fraction_per_stratum(spark):
    rows = [(f"pr{i}", "PR") for i in range(20)] + [(f"ac{i}", "AC") for i in range(3)]
    out = stratified_sample(_fact(spark, rows), ["uf"], "id", 0.1).collect()
    ids = [r.id for r in out]
    assert sum(i.startswith("pr") for i in ids) == 2
    # estrato pequeno não some
    assert sum(i.startswith("ac") for i in ids) == 1
    assert out[0].asDict().keys() == {"id", "uf"}


def test_sample_is_deterministic(spark):
    rows = [(f"x{i}", "SP") for i in range(50)]
    a = {r.id for r in stratified_sample(_fact(spark, rows), ["uf"], "id", 0.2).collect()}
    b = {r.id for r in stratified_sample(_fact(spark, list(reversed(rows))).repartition(4), ["uf"], "id", 0.2).collect()}
    assert a == b and len(a) == 10
