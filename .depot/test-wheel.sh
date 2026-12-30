#!/usr/bin/env bash
# Both jobs run the same tests against an installed wheel. Running in the
# checkout can import local Python sources and deselect integration tests.
set -euo pipefail
export DAFT_RUNNER=native
"$@" install dist/*.whl "daft-lance @ $CONNECTOR" pylance==15.0.0 pyarrow==25.0.1 lance-namespace==0.13.0 pandas pytest cloudpickle requests av==17.0.1 pillow==12.3.0
cp -R tests "$RUNNER_TEMP/"
cp tests/integration/checkpoint/test_checkpoint_lance.py "$RUNNER_TEMP/"
(
    cd "$RUNNER_TEMP"
    python -I -c 'import daft, os; from daft_lance.lance_data_sink import DAFT_CHECKPOINT_IDS; assert daft.__version__ == os.environ["VERSION"]'
    python -I -m pytest -q -rs -o markers=integration test_checkpoint_lance.py tests/file/test_video.py tests/io/av/test_video.py tests/file/test_file_seek.py \
        tests/sql/test_sql_scripts.py tests/sql/test_sql_materialized_views.py \
        tests/sql/test_sql_incremental_views.py tests/sql/test_sql_materialized_view_refresh.py \
        tests/sql/test_set_ops_order_by.py tests/sql/test_sql_show_tables.py tests/sql/test_sql_lance_reads.py tests/udf/test_udf_column_names.py \
        tests/checkpoint/test_checkpoint_config.py tests/checkpoint/test_checkpoint_readers.py
)
cd dist
printf 'Daft %s %s\ndaft-lance %s\n' "$VERSION" "$GITHUB_SHA" "$CONNECTOR" | tee SOURCES
shasum -a 256 ./*.whl SOURCES | tee SHA256SUMS
cat SOURCES SHA256SUMS >> "$GITHUB_STEP_SUMMARY"
