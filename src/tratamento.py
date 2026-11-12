import re
import unicodedata

from pyspark.sql import Column
from pyspark.sql import functions as F

MIN_DATE = "2012-01-01"

REGIAO_BY_UF_CODE = {
    "1": "Norte",
    "2": "Nordeste",
    "3": "Sudeste",
    "4": "Sul",
    "5": "Centro-Oeste",
}


def to_snake(name: str) -> str:
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", ascii_name)
    s = re.sub(r"([A-Z])([A-Z][a-z])", r"\1_\2", s)
    return s.lower()


def parse_date(col: Column, max_date) -> Column:
    if isinstance(max_date, str):
        max_date = F.lit(max_date).cast("date")
    # try_ devolve null em vez de estourar no modo ANSI (ligado por padrão no Spark 4)
    parsed = F.coalesce(
        F.try_to_timestamp(F.trim(col), F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(F.trim(col), F.lit("dd/MM/yyyy")),
    ).cast("date")
    in_range = (parsed >= F.lit(MIN_DATE).cast("date")) & (parsed <= max_date)
    return F.when(in_range, parsed)


def parse_decimal(col: Column) -> Column:
    # vírgula é decimal e ponto é milhar no padrão da ANEEL
    s = F.regexp_replace(F.regexp_replace(F.trim(col), r"\.", ""), ",", ".")
    return F.when(s.rlike(r"^-?\d+(\.\d+)?$"), s.cast("double"))


def days_between(start: Column, end: Column) -> Column:
    return F.when(end >= start, F.datediff(end, start))


def person_type(col: Column) -> Column:
    # o pedido traz CPF/CNPJ com máscara; o tamanho ainda diz PF ou PJ
    s = F.regexp_replace(col, r"[^0-9*]", "")
    return (
        F.when(s.rlike(r"^9+$"), F.lit("ignorado"))
        .when(F.length(s) == 11, F.lit("PF"))
        .when(F.length(s) == 14, F.lit("PJ"))
        .otherwise(F.lit("ignorado"))
    )
