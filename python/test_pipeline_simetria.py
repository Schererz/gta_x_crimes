from datetime import date, timedelta
from pathlib import Path
import sys
import tempfile

import polars as pl

PASTA_PYTHON = Path(__file__).resolve().parent
if str(PASTA_PYTHON) not in sys.path:
    sys.path.insert(0, str(PASTA_PYTHON))

import bench_utils
import cruzar_crimes_gtav
import gerar_graficos
import limpar_processed
import transformar_crimes


def _criar_massa_teste(tmp_path: Path) -> tuple[Path, Path]:
    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    df_2013 = pl.DataFrame(
        {
            "date": ["2013-09-01", "2013-09-01", "2013-09-01"],
            "year": [2013, 2013, 2013],
            "month": ["September", "SEPTEMBER", "September"],
            "state_abb": ["CA", "CA", "DC"],
            "state": ["California", "CALIFORNIA ", "District of Columbia"],
            "zip_code": ["00901", "00902", "20001"],
            "actual_index_total": ["10", "20", "999"],
            "actual_index_violent": ["2", "4", "100"],
            "actual_index_property": ["8", "16", "899"],
            "actual_murder": [None, "1", "5"],
            "actual_robbery_total": ["1", "2", "10"],
            "actual_assault_total": ["1", "1", "85"],
            "actual_burglary_total": ["3", "5", "200"],
            "actual_motor_vehicle_theft_total": ["2", "4", "199"],
            "actual_theft_total": ["3", "7", "500"],
        }
    )
    df_2013.write_csv(raw_dir / "offenses_known_monthly_2013.csv")

    inicio = date(2013, 8, 25)
    datas = [(inicio + timedelta(days=7 * i)).isoformat() for i in range(6)]
    vals = ["<1", "10", "20", "30", "NA", "40"]
    pl.DataFrame({"Time": datas, "GTA 5": vals}).write_csv(
        raw_dir / "time_series_US_20131231-2200_20261210-1222.csv"
    )

    pl.DataFrame(
        {
            "Region": ["California", "Texas"],
            "GTA 5": ["<1", "50"],
        }
    ).write_csv(raw_dir / "by_region_US_20131231-2200_20261210-1223.csv")

    return raw_dir, tmp_path / "data" / "processed"


def test_simetria_polars_streaming_e_duckdb_e_nao_contaminacao_graficos() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        raw_dir, proc_dir = _criar_massa_teste(tmp_path)
        log_csv = proc_dir / "historico_benchmarks.csv"
        fig_dir = tmp_path / "outputs" / "graficos"

        orig_registrar = bench_utils.registrar_benchmark

        def _registrar_isolado(*args, **kwargs):
            kwargs.setdefault("caminho_log", log_csv)
            return orig_registrar(*args, **kwargs)

        old_log = bench_utils.LOG_BENCH_CSV
        bench_utils.LOG_BENCH_CSV = log_csv
        bench_utils.registrar_benchmark = _registrar_isolado

        try:
            saida_crimes_polars = proc_dir / "crimes_polars"
            saida_crimes_stream = proc_dir / "crimes_stream"
            saida_crimes_duck = proc_dir / "crimes_duck"

            df_p = transformar_crimes.rodar_polars(
                engine="auto",
                formato_entrada="csv",
                formato_saida="parquet",
                anos=[2013],
                pasta_raw=raw_dir,
                saida_sem_ext=saida_crimes_polars,
            )
            df_s = transformar_crimes.rodar_polars(
                engine="streaming",
                formato_entrada="csv",
                formato_saida="parquet",
                anos=[2013],
                pasta_raw=raw_dir,
                saida_sem_ext=saida_crimes_stream,
            )
            linhas_d, cols_d = transformar_crimes.rodar_duckdb(
                formato_entrada="csv",
                formato_saida="parquet",
                anos=[2013],
                pasta_raw=raw_dir,
                saida_sem_ext=saida_crimes_duck,
            )

            df_d = pl.read_parquet(saida_crimes_duck.with_suffix(".parquet"))

            assert df_p.height == 1
            assert df_p["actual_index_total"][0] == 30
            assert df_p["qtd_agencias_linhas"][0] == 2
            assert df_s.equals(df_p)
            assert df_d.height == linhas_d
            assert df_d.width == cols_d
            assert df_d["actual_index_total"][0] == 30

            saida_cruz_p = proc_dir / "cruz_polars"
            saida_cruz_d = proc_dir / "cruz_duck"

            df_cp = cruzar_crimes_gtav.rodar_polars(
                engine="streaming",
                formato_entrada="parquet",
                formato_saida="parquet",
                anos=[2013],
                base_crimes_sem_ext=saida_crimes_polars,
                saida_sem_ext=saida_cruz_p,
                pasta_raw=raw_dir,
            )
            cruzar_crimes_gtav.rodar_duckdb(
                formato_entrada="parquet",
                formato_saida="parquet",
                anos=[2013],
                base_crimes_sem_ext=saida_crimes_duck,
                saida_sem_ext=saida_cruz_d,
                pasta_raw=raw_dir,
            )
            df_cd = pl.read_parquet(saida_cruz_d.with_suffix(".parquet"))

            assert df_cp.height == df_cd.height == 1
            assert df_cp["gta5_regiao_indice_2013"][0] == 0.5
            assert df_cd["gta5_regiao_indice_2013"][0] == 0.5

            qtd_antes_graficos = bench_utils.carregar_historico_benchmarks(log_csv).height
            gerar_graficos.plotar_benchmarks(caminho_log=log_csv, pasta_saida=proc_dir)
            gerar_graficos.plotar_serie_temporal_us(
                formato="parquet",
                base_sem_ext=saida_cruz_p,
                pasta_fig=fig_dir,
            )
            gerar_graficos.resumo_antes_depois(
                formato="parquet",
                base_sem_ext=saida_cruz_p,
            )
            qtd_apos_graficos = bench_utils.carregar_historico_benchmarks(log_csv).height
            assert qtd_apos_graficos == qtd_antes_graficos

            removidos = limpar_processed.limpar_arquivos_processados(
                pastas_limpar=[proc_dir, fig_dir],
                pastas_protegidas=[],
                arquivos_manter={"historico_benchmarks.csv"},
            )
            assert len(removidos) > 0
            assert log_csv.exists()
        finally:
            bench_utils.registrar_benchmark = orig_registrar
            bench_utils.LOG_BENCH_CSV = old_log


if __name__ == "__main__":
    test_simetria_polars_streaming_e_duckdb_e_nao_contaminacao_graficos()
    print("Todos os testes passaram com sucesso.")