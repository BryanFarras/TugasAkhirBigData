"""Tes pembaruan tabel gold di HBase, memakai tabel berawalan ``test_``.

    python -m tests.test_serving_tables
"""
import happybase

from storage.serving_tables import GRID_PRIORITY, replace_table

PREFIX = "test_"


def main() -> None:
    connection = happybase.Connection("localhost", 9090, timeout=60_000)
    name = PREFIX + GRID_PRIORITY
    if name.encode() in connection.tables():
        connection.delete_table(name, disable=True)
    try:
        first = [{"priority_rank": i, "grid_id": f"g{i}", "wilayah_gambut": "Riau"} for i in (1, 2, 3)]
        second = [{"priority_rank": 1, "grid_id": "g9", "wilayah_gambut": None}]
        assert replace_table(connection, GRID_PRIORITY, first, PREFIX) == 3
        assert replace_table(connection, GRID_PRIORITY, second, PREFIX) == 1
        rows = dict(connection.table(name).scan())
        # Baris basi hilang, dan kolom yang kini kosong tidak mewarisi nilai lama.
        assert rows == {b"0001": {b"d:priority_rank": b"1", b"d:grid_id": b"g9"}}, rows
        print("TEST PASS serving tables")
    finally:
        connection.delete_table(name, disable=True)
        connection.close()


if __name__ == "__main__":
    main()
