# load the files containg the scripts
# this allows to attach the scripts to the app
import typer

from . import ducklake, snp_analysis, snp_database

app = typer.Typer(help="Commands to handle NINAGEN tasks")


app.command(help="Convert SNP excel sheet to parquet")(
    snp_database.snp_database_normalize
)
app.command(help="Convert SNP csv of an analysis to a parquet file")(
    snp_analysis.snp_analysis_to_parquet
)
app.command()(ducklake.sync_ducklake)
