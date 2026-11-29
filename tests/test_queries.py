from warehouse.queries import load_queries, render


def test_load_queries_has_ten_names():
    q = load_queries()
    assert len(q) == 10
    assert list(q)[0] == "q01_conexoes_mensais" and list(q)[-1] == "q10_tipo_pessoa_uf"


def test_render_replaces_params():
    sql = "select * from x where (:uf is null or uf = :uf) and ano between :ano_ini and :ano_fim"
    out = render(sql, {"uf": "PR", "ano_ini": None, "ano_fim": 2025})
    assert out == "select * from x where ('PR' is null or uf = 'PR') and ano between NULL and 2025"


def test_render_escapes_quotes():
    assert render(":uf", {"uf": "a'b"}) == "'a''b'"


def test_every_query_orders_output():
    for name, sql in load_queries().items():
        assert "ORDER BY" in sql.upper().split(")")[-1] or sql.upper().rstrip().rfind("ORDER BY") > sql.upper().rfind("FROM"), name
