import csv
import io
import pathlib
import re

import duckdb
import typer


def snp_analysis_to_parquet(
    file: str = typer.Argument(help="Path to the csv file"),
) -> None:
    """
    Convert the csv to a parquet file

    :param file: Path to the file csv containing the resut of a SNP analysis
    :type file: str
    """
    filepath = pathlib.Path(file)
    with duckdb.connect() as db, filepath.open(encoding="utf-8") as source:
        snp_calls(db, source.read()).write_parquet(
            str(filepath.with_suffix(".parquet"))
        )


def snp_calls(
    db: duckdb.DuckDBPyConnection, text: str, *, for_lake: bool = False
) -> duckdb.DuckDBPyRelation:
    sections = text.replace("\r", "").split("\n\n")
    if len(sections) < 3 or len(sections[2].split("\n")) < 3:
        raise ValueError("Missing SNP calls section")
    calls = "\n".join(sections[2].split("\n")[2:])
    if for_lake:
        # Validate complete records before DuckDB's sniffer infers the layout.
        try:
            dialect = csv.Sniffer().sniff(calls.split("\n", 1)[0], delimiters=",;\t|")
            rows = csv.reader(io.StringIO(calls), dialect, strict=True)
            width = len(next(rows))
            if any(len(row) != width for row in rows):
                raise ValueError("Inconsistent field count in SNP calls")
        except (csv.Error, StopIteration) as error:
            raise ValueError("Invalid SNP calls CSV") from error
    # Keep the original position and sample ID text through CSV inference.
    types = ["VARCHAR", "VARCHAR"] if for_lake else None
    table = db.read_csv(io.BytesIO(calls.encode()), dtype=types)
    columns = table.columns
    if (
        len(columns) < 3
        or not re.fullmatch(r"column0+", columns[0])
        or not re.fullmatch(r"column0*1", columns[1])
    ):
        raise ValueError("SNP calls need position, sample ID and gene columns")
    # DuckDB pads the unnamed columns according to the number of columns.
    renamed = table.select(
        f"* rename ({columns[0]} as position, {columns[1]} as genlab_id)"
    )
    if for_lake:
        # Validate every row before unpivot can discard rows with no calls.
        invalid = (
            renamed.filter("""
                position IS NULL
                OR NOT regexp_full_match(position, '[+-]?[0-9]+')
                OR try_cast(position AS INTEGER) IS NULL
            """)
            .select("position")
            .limit(1)
            .fetchall()
        )
        if invalid:
            ((position,),) = invalid
            raise ValueError(f"Invalid SNP position {position!r}: expected an INTEGER")
        renamed = renamed.select("* replace (CAST(position AS INTEGER) AS position)")
    unpivoted = renamed.query(
        virtual_table_name="sample_positions",
        sql_query="""
            unpivot sample_positions
            on * exclude (position, genlab_id)
        """,
    )
    if unpivoted is None:
        raise RuntimeError("SNP unpivot did not return a relation")
    return unpivoted.filter("genlab_id != 'NTC'").select("""
        position,
        genlab_id,
        name as gene,
        case
            when lower(value) in ('no call') then 0
            when value[1] = 'T' then 4
            when value[1] = 'G' then 3
            when value[1] = 'C' then 2
            when value[1] = 'A' then 1
            else try_cast(value[1] as int)
        end as alle1,
        case
            when lower(value) in ('no call') then 0
            when value[3] = 'T' then 4
            when value[3] = 'G' then 3
            when value[3] = 'C' then 2
            when value[3] = 'A' then 1
            else try_cast(value[3] as int)
        end as alle2
    """)
