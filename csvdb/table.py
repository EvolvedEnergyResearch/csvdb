
import gzip
import io
import zstandard as zstd
import logging
import pandas as pd
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pdb
import re
import time
import os
import sys
import pickle
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor

from .error import *
from .utils import filter_query, register_row_index

_CACHE_FORMAT = 1

# threads used to parse the files of a multi-file (.csvd) table
_READ_THREADS = min(8, os.cpu_count() or 1)


def _read_output_csv_polars(fn):
    """Parse one output-table CSV with polars and return a pandas DataFrame equivalent to
    ``pd.read_csv(..., na_values='')``. See ``_read_output_polars_frame``."""
    return _read_output_polars_frame(fn).to_pandas()


def _read_output_polars_frame(fn):
    """Parse one output-table CSV with polars (the frame ``_read_output_csv_polars`` converts to
    pandas). polars ``read_csv`` is ~2x faster than pandas.

    Raises to signal the caller to fall back to pandas. We deliberately fall back for files
    whose header polars names differently from pandas (blank headers -> pandas 'Unnamed: N';
    duplicate headers -> pandas 'x.1' vs polars 'x_duplicated_0'), detected by comparing against
    a cheap pandas header read, so downstream index level names stay identical. Any other polars
    error (locked file, exotic type) also falls back. ``infer_schema_length=10000`` scans enough
    rows to type mixed columns (e.g. ints + 'not applicable') that crash the default 100-row
    inference. See tools/POLARS_WRITTEN_SYSTEM_FINDINGS.md in the RIO repo.
    """
    if fn.endswith('.gz'):
        with gzip.open(fn, 'rb') as f:
            src = f.read()
        pd_cols = pd.read_csv(io.BytesIO(src), nrows=0).columns
    else:
        src = fn
        pd_cols = pd.read_csv(fn, nrows=0).columns
    pldf = pl.read_csv(src, infer_schema_length=10000)
    # Defer to pandas whenever the two engines would name columns differently (blank/duplicate
    # headers); downstream strips column names, so compare stripped.
    if [c.strip() for c in pldf.columns] != [str(c).strip() for c in pd_cols]:
        raise ValueError("header columns differ from pandas; deferring to pandas")
    return pldf

# Parquet metadata key holding a table's column order as a JSON list (RIO's writer sets it).
# A table's index is its non-value columns in column order, and RIO reads the index levels by
# position, so the order recorded at write time is restored on read.
COLUMN_ORDER_KEY = 'csvdb.column_order'

def parquet_column_order(fn):
    """The column order recorded in a Parquet file's metadata, or None if none was recorded."""
    order = pl.read_parquet_metadata(fn).get(COLUMN_ORDER_KEY)
    return None if order is None else json.loads(order)

def _read_parquet(fn):
    """A Parquet table as pandas, categorical columns as object strings to match the CSV path.
    RIO writes these with the types its CSV round trip gives, so the frame matches what
    ``_read_output_csv_polars`` returns for the same table written as CSV. Columns come back in
    the order recorded in the file's metadata. A file without one (rewritten by a tool that
    drops Parquet metadata, such as pandas or polars) keeps its own order, with a warning."""
    pldf = pl.read_parquet(fn)
    order = parquet_column_order(fn)
    if order is None:
        logging.warning("%s has no recorded column order, so its index levels follow the file's "
                        "column order. Rewrite it with RIO, or keep its Parquet metadata.", fn)
    elif sorted(order) != sorted(pldf.columns):
        raise ValueError(f"{fn}: columns {pldf.columns} do not match the recorded order {order}")
    else:
        pldf = pldf.select(order)
    pldf = pldf.with_columns(pl.col(c).cast(pl.String) for c, dtype in pldf.schema.items()
                             if dtype in (pl.Categorical, pl.Enum))
    return pldf.to_pandas()

# --- output tables without a Python string per row -------------------------------------------
# An output table's frame is its non-value columns as a sorted MultiIndex over one 'value' column.
# The general path builds it from a pandas frame with an object column per string key (one Python
# str per row: 9.7M rows x 6 keys for RIO's w_ELECTRICITY_SHAPE, ~6 GB transient) and then
# set_index/sort_index. The route below reads the key columns as Arrow dictionaries (Parquet) or
# dictionary-encodes polars' string buffers (CSV), so only the distinct strings become Python
# objects, and assembles the same MultiIndex from codes:
#   - levels: the sorted distinct values of each column, which is what set_index gives (its
#     factorize sorts them); strings as an object Index of str, numbers in their own dtype;
#   - row order: a stable lexsort of the codes, which is what sort_index does on those levels
#     (rows with equal keys keep their file order);
#   - then the same NaN -> None conversion (`_nan_to_none`) the general path applies.
# Tables outside what this reproduces exactly (nulls in a key, NaN in a float key, a sensitivity
# column, fewer than two keys, other types, no 'value' column) return None and take the general path.

def _is_arrow_string(t):
    return pa.types.is_string(t) or pa.types.is_large_string(t) or \
        (hasattr(pa.types, 'is_string_view') and pa.types.is_string_view(t))


def _arrow_key_codes(col):
    """(codes, level) of one key column: level is the sorted distinct values, codes index it."""
    t = col.type
    if pa.types.is_dictionary(t):
        if not _is_arrow_string(t.value_type):
            return None
    elif _is_arrow_string(t):
        col = pc.dictionary_encode(col)
    elif pa.types.is_integer(t) or pa.types.is_floating(t):
        v = col.to_numpy()
        if v.dtype.kind == 'f' and np.isnan(v).any():
            return None
        level, codes = np.unique(v, return_inverse=True)
        return codes.astype(np.int32), pd.Index(level)
    else:
        return None
    if col.num_chunks > 1:
        col = col.unify_dictionaries()
    chunks = col.chunks
    if not chunks:
        return np.zeros(0, dtype=np.int32), pd.Index([], dtype=object)
    indices = np.concatenate([ch.indices.to_numpy(zero_copy_only=False) for ch in chunks])
    distinct = np.array(chunks[0].dictionary.to_pylist(), dtype=object)
    used = np.unique(indices)
    # code point order, as Python compares str (and as set_index's factorize sorts them)
    text = distinct[used].astype(str)
    sort = np.argsort(text, kind='stable')
    text = text[sort]
    if len(text) > 1 and not (text[1:] != text[:-1]).all():
        return None     # a dictionary repeating a value: leave it to the general path
    used = used[sort]
    remap = np.empty(len(distinct), dtype=np.int32)
    remap[used] = np.arange(len(used), dtype=np.int32)
    return remap[indices], pd.Index(distinct[used], dtype=object)


def _indexed_output_frame(table, idx_cols):
    """The output-table frame of a pyarrow Table whose columns are `idx_cols` plus 'value', or
    None when the general path must build it (see the note above)."""
    if len(idx_cols) < 2 or SENSITIVITY_COL in idx_cols:
        return None
    value = table.column('value')
    if value.null_count or not (pa.types.is_float64(value.type) or pa.types.is_int64(value.type)):
        return None
    levels, codes = [], []
    for c in idx_cols:
        col = table.column(c)
        if col.null_count:
            return None
        kc = _arrow_key_codes(col)
        if kc is None:
            return None
        codes.append(kc[0])
        levels.append(kc[1])
    order = np.lexsort(codes[::-1])
    values = value.to_numpy()[order]
    index = pd.MultiIndex(levels=levels, codes=[c[order] for c in codes], names=idx_cols,
                          verify_integrity=False)
    del codes
    return _nan_to_none(pd.DataFrame({"value": values}, index=index))


def _read_output_indexed(fn, filter_columns):
    """An output table's finished frame and its column order (filtered columns included, as the
    general path sees them) read through the route above, or None to take the general path."""
    if fn.endswith('.parquet'):
        order = parquet_column_order(fn)
        if order is None or any(c != c.strip() for c in order):
            return None
        schema = pq.read_schema(fn)
        if sorted(order) != sorted(schema.names):
            return None   # the general path raises the error
        cols = [c for c in order if c not in filter_columns]
        if 'value' not in cols:
            return None
        strings = [c for c in cols if _is_arrow_string(schema.field(c).type)]
        table = pq.read_table(fn, columns=cols, read_dictionary=strings)
    elif fn.endswith(('.csv', '.csv.gz')):
        try:
            pldf = _read_output_polars_frame(fn)
        except Exception:
            return None   # the general path falls back to pandas
        order = [c.strip() for c in pldf.columns]
        if len(set(order)) != len(order):
            return None
        pldf.columns = order
        cols = [c for c in order if c not in filter_columns]
        if 'value' not in cols:
            return None
        table = pldf.select(cols).to_arrow()
        del pldf
    else:
        return None
    frame = _indexed_output_frame(table, [c for c in cols if c != 'value'])
    del table
    pa.default_memory_pool().release_unused()
    return None if frame is None else (frame, order)


def _box_floats_once(values):
    """A float64 array as the object array `replace({np.nan: None})` makes of it (a Python float
    per value, None for NaN), with one float object per distinct value instead of one per row.
    Distinct means distinct bits, so -0.0 and 0.0 stay apart."""
    codes, distinct = pd.factorize(values.view(np.int64))
    boxed = np.empty(len(distinct), dtype=object)
    boxed[:] = distinct.view(np.float64).tolist()
    out = boxed[codes]
    out[np.isnan(values)] = None
    return out


def _nan_to_none(df):
    """`df.replace({np.nan: None})`, whose float columns come back as object columns of Python
    floats with None for NaN (every float column of a block holding any NaN, as pandas upcasts
    the block). Each such column is boxed again with one float object per distinct value (a
    table's year, vintage and value columns repeat a few values over millions of rows), so it
    holds a pointer per row instead of a pointer and a 24-byte float. Same values, types and
    dtypes as replace gives."""
    out = df.replace({np.nan: None})
    for i, (before, after) in enumerate(zip(df.dtypes.values, out.dtypes.values)):
        if before == np.float64 and after == object:
            # written into replace's own array (isetitem would split the block, and the rest
            # of it would keep the replaced column's floats alive)
            out.iloc[:, i] = _box_floats_once(df.iloc[:, i].to_numpy())
    return out


# This string is inserted into sensitivity columns when value == None,
# to allow sensitivity to be used in dataframe indices.
REF_SENSITIVITY = '_reference_'

SENSITIVITY_COL = 'sensitivity'

Verbose = False

class CsvTable(object):
    def __init__(self, db, tbl_name, metadata, output_table, compile_sensitivities, mapped_cols=None, filter_columns=None):
        self.db = db
        self.name = tbl_name
        self.metadata = metadata
        self.output_table = output_table
        self.compile_sensitivities = compile_sensitivities
        self.data = None
        self.str_cols = mapped_cols.get(tbl_name, None) if mapped_cols else None
        self.filter_columns = filter_columns or []
        self.data_class = None
        self.load_all()

    def _compute_metadata(self):
        md = self.metadata
        if md.data_table:
            return

        tbl_name = self.name
        all_cols = self.get_columns()

        key_col   = md.key_col
        df_cols   = md.df_cols
        drop_cols = md.drop_cols + self.filter_columns
        non_attr_cols = []

        if not md.attr_cols:
            non_attr_cols = df_cols + drop_cols
            md.attr_cols = [col for col in all_cols if col not in non_attr_cols]

        attr_cols = md.attr_cols

        # verify that key col is included in the the attr cols
        if md.has_key_col and key_col not in attr_cols:
            raise CsvdbException("Table {}: key_col '{}' is not present in attr_cols {}".format(tbl_name, key_col, sorted(attr_cols)))

        # verify that all specified cols are present
        specified_cols = set(attr_cols + non_attr_cols)
        missing = specified_cols - set(all_cols)
        if missing:
            raise CsvdbException("Table {}: cols {} are not present in table".format(tbl_name, sorted(missing)))

    def _compute_output_metadata(self, columns=None):
        md = self.metadata
        if md.data_table:
            return

        # tbl_name = self.name
        columns = self.get_columns() if columns is None else columns
        all_cols =  [x for x in columns if x not in self.filter_columns]
        md.key_col = None
        md.df_value_col = ['value']
        md.df_cols = all_cols
        md.drop_cols = self.filter_columns
        md.attr_cols = [col for col in all_cols if col not in md.df_value_col]

    def _compute_sensitivity_metadata(self):
        md = self.metadata
        if md.data_table:
            return
        # tbl_name = self.name
        all_cols = self.get_columns()
        md.key_col = md.key_col
        md.df_value_col = ['sensitivity']
        md.df_cols = ([md.key_col] if md.key_col else []) + md.df_filters + md.df_value_col
        md.attr_cols = None
        md.drop_cols = [col for col in all_cols if col not in md.df_cols]


    def __str__(self):
        return "<{} {}>".format(self.__class__.__name__, self.name)

    def load_all(self):
        if self.data is not None:
            return self.data

        cache_path = self._cache_path()
        if cache_path and self._load_from_cache(cache_path):
            return
        self._load_from_files()
        if cache_path:
            self._write_cache(cache_path)

    # --- optional on-disk cache of the loaded table --------------------------------------
    # The cache holds the finished `self.data` and the metadata fields load_all computes, as a
    # pickle (which round-trips every dtype and python object exactly). It is never edited: an
    # entry's file name carries a hash of everything the load depends on -- each source file's
    # path, size and mtime, the table's metadata before loading, the load flags, and the csvdb,
    # pandas, numpy and python versions -- so any change selects a new name and the table is
    # parsed again. Off unless CSVDB_TABLE_CACHE names a directory.
    _MD_SLOTS = ('key_col', 'has_key_col', 'attr_cols', 'df_cols', 'df_value_col', 'df_filters',
                 'drop_cols', 'lowcase_cols')

    def _md_state(self):
        md = self.metadata
        return tuple((s, getattr(md, s, None)) for s in self._MD_SLOTS)

    def _cache_path(self):
        cache_dir = os.environ.get('CSVDB_TABLE_CACHE')
        if not cache_dir:
            return None
        filename = self.db.file_for_table(self.name)
        files = filename if type(filename) is list else [filename]
        files = sorted(f for f in files if f and f.endswith(('.gz', '.zst', '.csv', '.parquet')))
        if not files:
            return None
        h = hashlib.sha1()
        try:
            for f in files:
                st = os.stat(f)
                h.update(repr((os.path.normcase(os.path.abspath(f)), st.st_size, st.st_mtime_ns)).encode())
        except OSError:
            return None
        h.update(repr((_CACHE_FORMAT, sys.version_info[:3], pd.__version__, np.__version__, self.name,
                       self.output_table, self.compile_sensitivities,
                       sorted(self.str_cols) if self.str_cols else None, list(self.filter_columns),
                       repr(self._md_state()))).encode())
        return os.path.join(cache_dir, '{}-{}.pkl'.format(self.name, h.hexdigest()[:20]))

    def _load_from_cache(self, path):
        try:
            with open(path, 'rb') as f:
                data, md_state = pickle.load(f)
        except (OSError, EOFError, pickle.UnpicklingError, ValueError):
            return False
        md = self.metadata
        for slot, value in md_state:
            setattr(md, slot, value)
        self.data = data
        if data is not None and not self.output_table and not self.compile_sensitivities and md.key_col:
            register_row_index(self.data, md.key_col)
        return True

    def _write_cache(self, path):
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = '{}.{}.tmp'.format(path, os.getpid())
            with open(tmp, 'wb') as f:
                pickle.dump((self.data, self._md_state()), f, protocol=5)
            os.replace(tmp, path)
        except OSError as e:
            logging.debug("csvdb: could not write table cache %s: %s", path, e)

    def _load_from_files(self):
        db = self.db
        tbl_name = self.name
        filename = db.file_for_table(tbl_name)

        if not filename:
            raise CsvdbException('Missing filename for table "{}"'.format(tbl_name))

        # Avoid reading empty strings as nan (sensitivity column must be None)
        converters = {col: str for col in self.str_cols} if self.str_cols else {}

        if type(filename) is not list:
            filename = [filename]

        # an output table from one file, read without a Python string per row when it qualifies
        if (self.output_table and not self.compile_sensitivities and len(filename) == 1
                and not self.metadata.data_table):
            try:
                indexed = _read_output_indexed(filename[0], self.filter_columns)
            except OSError:
                indexed = None      # the general path below waits and retries
            if indexed is not None:
                self.data, columns = indexed
                self._compute_output_metadata(columns)
                return

        def read_file(fn):
            wait = 1
            while True:
                try:
                    # Fast path: output tables (the written-system w_*.csv read path) have no
                    # converters/key_col/sensitivity handling, so parse with polars (~2x faster)
                    # and hand back a pandas DataFrame. Falls back to the pandas read below for
                    # blank/duplicate-header files or any polars error, keeping behavior identical.
                    parsed = None
                    if fn.endswith('.parquet'):
                        parsed = _read_parquet(fn)
                    elif self.output_table:
                        try:
                            parsed = _read_output_csv_polars(fn)
                        except Exception as e:
                            logging.debug("polars read fallback for %s: %s", fn, e)
                    if parsed is None:
                        if fn.endswith('.gz'):
                            with gzip.open(fn, 'r', encoding=None) as f:
                                parsed = pd.read_csv(f, index_col=None, converters=converters, na_values='', low_memory=False)
                        elif fn.endswith('.zst'):
                            with zstd.open(fn, 'rt', encoding='utf-8', errors='replace') as f:
                                parsed = pd.read_csv(f, index_col=None, converters=converters, na_values='', low_memory=False)
                        else:
                            with open(fn, 'r', encoding='utf-8', errors='replace') as f:
                                parsed = pd.read_csv(f, index_col=None, converters=converters, na_values='', low_memory=False)
                    return parsed
                except (OSError, pd.errors.EmptyDataError) as e:
                    if wait<=7200:
                        print('Pausing {} seconds. Error: "{}" when reading path: {}'.format(wait, e, fn))
                        time.sleep(wait)
                        wait *= 2
                    else:
                        raise

        filename = [fn for fn in filename if fn.endswith(('.gz', '.zst', '.csv', '.parquet'))]
        # The files of a .csvd directory are parsed independently, so several are parsed at
        # once: pandas' C parser releases the GIL while it tokenizes. Each file is parsed
        # exactly as before and the frames are concatenated in file order.
        workers = min(len(filename), _READ_THREADS)
        if workers > 1:
            with ThreadPoolExecutor(workers) as pool:
                dfs = list(pool.map(read_file, filename))
        else:
            dfs = [read_file(fn) for fn in filename]

        unique_columns_tups = set([tuple(df.columns) for df in dfs])
        if len(unique_columns_tups) > 1:
            unique_columns_sets = set([frozenset(df.columns) for df in dfs])
            if len(unique_columns_sets) > 1:
                raise CsvdbException('Columns found to differ between csv directory files. Columns include: {}'.format(unique_columns_sets))
            else:
                self.data = df =  pd.concat(dfs,sort=True).reset_index(drop=True)
        else:
            self.data = df = pd.concat(dfs).reset_index(drop=True)


        # TODO: skip this given data cleaning methods?
        # drop leading or trailing blanks from column names
        df.columns = [col.strip() for col in df.columns]
        if self.output_table:
            self._compute_output_metadata()
        elif self.compile_sensitivities:
            self._compute_sensitivity_metadata()
        else:
            self._compute_metadata()

        md = self.metadata
        col = md.key_col

        # Raise error if the key column is missing any values
        if col and len(df):
            if (col not in df.columns):
                raise MissingKeyColumn(tbl_name, col)

            if df[col].hasnans:
                df = df[~df[col].isnull()].copy()
                # raise MissingKeyValue(tbl_name, col)

            # ensure that keys are read as strings
            df.loc[:, col] = df[col].astype(str)

        # TODO: Document this
        # Convert empty (NaN) sensitivities to value of REF_SENSITIVITY
        if self.has_sensitivity_col(df):
            df[SENSITIVITY_COL] = df[SENSITIVITY_COL].astype(object)
            df.loc[pd.isnull(df[SENSITIVITY_COL]), SENSITIVITY_COL] = REF_SENSITIVITY

        elif self.compile_sensitivities:
            # if the data doesn't have a sensitivity column and we are compiling sensitivities, data is just None
            self.data = None
            return

        # Convert all remaining NaN values to None (N.B. can't do inplace with non nan value)
        if self.output_table:
            df = df.set_index([c for c in md.df_cols if c not in md.df_value_col]).sort_index()

        elif self.compile_sensitivities:
            df = df[md.df_cols]
            df = df.rename(columns={md.key_col:'name'})

            for filter_num, filter in enumerate(md.df_filters):
                df[filter] = filter + ':' + df[filter]
                df = df.rename(columns={filter: 'filter{}'.format(filter_num+1)})

            df = df.drop_duplicates()

        # self.data = df = df.where(~pd.isnull(df), other=None) # this no longer works: https://stackoverflow.com/questions/14162723/replacing-pandas-or-numpy-nan-with-a-none-to-use-with-mysqldb
        self.data = df = _nan_to_none(df)

        drop_cols = [x for x in self.filter_columns if x in self.data.columns]
        if drop_cols:
            self.data.drop(drop_cols, axis='columns', inplace=True)

        if not self.output_table and not self.compile_sensitivities and md.key_col:
            register_row_index(self.data, md.key_col)

        rows, cols = df.shape
        if Verbose:
            print("Cached {} rows, {} cols for table '{}' from {}".format(rows, cols, tbl_name, filename))

    def has_sensitivity_col(self, df=None):
        df = self.data if df is None else df
        return SENSITIVITY_COL in df.columns

    def get_row(self, key_col, key, scenario=None, allow_multiple=False, raise_error=False, **filters):
        """
        Get a tuple for the row with the given id in the table associated with this class.
        Expects to find exactly one row with the given id. The `key` and `scenario` together
        with any filters must form a unique key. User must instantiate the database before
        calling this method.

        :param key_col: (str) the name of the column holding the key value
        :param key: (str) the unique id of a row in `table`
        :param scenario: (instance of subclass of csvdb.AbstractScenario), or None
        :param allow_multiple: (bool) whether to allow multiple rows to be returned (else it's an error.)
        :param raise_error: (bool) whether to raise an error or return None if the
           {`key`, `scenario`} combination is not found in `table`.
        :param filters: (dict) any addition colname/value pairs to use to isolate the row of interest
        :return: (tuple) of values in the order the columns are defined in the table
        :raises RowNotFound: if raise_error is True and the {`key`, `scenario`} combination
            is not present in `table`.
        """
        name = self.name
        if self.data is None:
            raise CsvdbException('No data has been loaded for table {}'.format(name))

        filters[key_col] = key

        if scenario and self.has_sensitivity_col():
            sens = scenario.get_sensitivity(name, key, **filters)
            if sens:
                filters[SENSITIVITY_COL] = sens

        rows = filter_query(self.data, filters)
        # same tuples iterrows() gives: it boxes each row of rows.values (object when the dtypes
        # are mixed, else the common dtype) through a Series, whose iteration yields .item()
        tups = [tuple(r.tolist()) for r in rows.values]

        count = len(tups)
        if count == 0:
            if raise_error:
                raise RowNotFound(name, key)
            else:
                return None

        if count > 1:
            if allow_multiple:
                return tups
            else:
                raise DuplicateRowsFound(name, key)

        return tups[0]

    def get_columns(self):
        return list(self.data.columns)
