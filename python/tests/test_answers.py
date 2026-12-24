"""Every query of the repository's lists, its rows against DuckDB's."""

import matrix


def test_every_answer_is_duckdbs() -> None:
    matrix.check(lambda answer: [tuple(row.values()) for row in answer])
