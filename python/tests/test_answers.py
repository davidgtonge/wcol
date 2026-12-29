"""Every query of the repository's lists, its rows against DuckDB's."""

import matrix


def test_every_answer_is_duckdbs() -> None:
    matrix.check(lambda answer: [tuple(row.values()) for row in answer])


def test_rows_pair_however_their_numbers_are_written() -> None:
    for ours, theirs, in_order, in_any in [
        ([[1.0], [2.5]], [[1], [2.5]], True, True),
        ([[1.0], [2.5], [10.0]], [[10], [1], [2.5]], False, True),
        ([[1e16], [12.0]], [[10**16], [12]], True, True),
        ([[-0.0], [-5.0]], [[0], [-5]], True, True),
        ([[2.0, "b"], [2.0, "a"]], [[2, "a"], [2, "b"]], False, True),
        ([[1], [2]], [[1.5], [2]], False, False),
        ([[1.0], [1.0], [10.0]], [[1], [10], [10]], False, False),
        ([["1"], [2.0]], [[1], [2]], False, False),
        # One past 2**53 is a text, so that its last digit counts.
        ([["9007199254740993"]], [["9007199254740992"]], False, False),
    ]:
        for ordered, same in [(True, in_order), (False, in_any)]:
            found = matrix.same(ours, {"rows": theirs, "ordered": ordered})
            assert found is same, (ours, theirs, ordered)
