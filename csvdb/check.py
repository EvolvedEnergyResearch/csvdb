
from glob import glob
import os
from .error import CsvdbException, ValidationFormatError
import numpy as np

_True  = ['t', 'y', 'true',  'yes', 'on']
_False = ['f', 'n', 'false', 'no',  'off']
_Bool  = _True + _False

def str_to_bool(value):
    return isinstance(value, str) and value.lower() in _True

def _bad_values(series, nullable, is_ok):
    """(row label, value) pairs of `series` failing `is_ok`; None is allowed if `nullable`."""
    return [(i, value) for i, value in series.items()
            if not (value is None and nullable) and not is_ok(value)]

def _parses_as(aType, value):
    try:
        aType(value)
        return True
    except:
        return False

# The function names appear in clean_table's messages ("failed data type check with function ...")
def _is_bool(value):
    return isinstance(value, (bool, np.bool_)) or (isinstance(value, str) and value.lower() in _Bool)

def _check_bool(series, nullable):
    return _bad_values(series, nullable, _is_bool)

def _check_str(series, nullable):
    return _bad_values(series, nullable, lambda value: isinstance(value, str))

def _check_float(series, nullable):
    return _bad_values(series, nullable, lambda value: _parses_as(float, value))

def _check_int(series, nullable):
    return _bad_values(series, nullable, lambda value: _parses_as(int, value))

_check_fns = {
    'int'            : _check_int,
    'float'          : _check_float,
    'bool'           : _check_bool,
    'str'            : _check_str,
}

def _is_float(s):
    """
    Return whether the string value represents a float

    :param s: (str) a string
    :return: (bool) whether it looks like a float
    """
    try:
        float(s)
        return True
    except ValueError:
        return False

def _extract_name(path):
    """
    From, say, '/database/ShapeData/pv_utility_2-axis.csv.gz', return the
    basename of the file up to the first '.', i.e., 'pv_utility_2-axis'

    :param path: (str) a pathname
    :return: (str) return the basename of the path up to the first '.', if any.
    """
    return os.path.basename(path).split('.')[0]

# we have a set of valid inputs, but also want to allow null
# we have a referenced table and referenced field, but also want to add additional valid options to it (less critical)
# we have a foreign key constraint within the same table
# we have a column that is not null if and when another column is not null (these are indicated by 'linked_column' == True)

# Stores a row of data from validation.csv in an object, after performing some type
# checking and conversion. Also collects values from a referenced folder or table.col.
class ValidationInfo(object):
    def __init__(self, db, table_name, column_name, not_null, linked_column,
                 dtype, folder, ref_tbl, ref_col, ref_tbl2, ref_col2, ref_tbl3, ref_col3,
                 cascade_delete, extra_values):
        self.table_name = table_name
        self.column_name = column_name
        self.not_null = str_to_bool(not_null)
        self.linked_column = linked_column
        self.dtype = dtype.lower()
        self.type_func = _check_fns[self.dtype] if dtype else None
        self.folder = folder
        self.ref_tbl = ref_tbl
        self.ref_col = ref_col
        self.ref_tbl2 = ref_tbl2
        self.ref_col2 = ref_col2
        self.ref_tbl3 = ref_tbl3
        self.ref_col3 = ref_col3
        self.cascade_delete = str_to_bool(cascade_delete)

        self.values = []    # all legal values given

        if self.folder:
            pattern = os.path.join(db.pathname, self.folder, '*')
            paths = glob(pattern)
            self.values = list(map(_extract_name, paths))

        elif ref_tbl and ref_col:
            for tbl_name, col_name in self.ref_pairs():
                try:
                    tbl = db.get_table(tbl_name)
                except CsvdbException:
                    raise ValidationFormatError("unknown table '{}'".format(tbl_name))

                if col_name not in tbl.data.columns:
                    raise ValidationFormatError("unknown column '{}' in table '{}'".format(col_name, tbl_name))

                self.values += list(tbl.data[col_name].unique())

            # TODO: handle this in metadata?
            if ref_col == 'shape':
                self.values.append(None)

        if extra_values:
            # parse / validate numbers
            if all(map(str.isdigit, extra_values)):
                extra_values = list(map(int, extra_values))
            elif all(map(_is_float, extra_values)):
                extra_values = list(map(float, extra_values))

            self.values += extra_values

        self.extra_values = extra_values or []

    def __str__(self):
        return "<ValidationInfo {}.{}>".format(self.table_name, self.column_name)

    def check_kind(self):
        """
        Which check clean_table/validate_table will run for this rule, mirroring
        their values-before-type_func precedence: 'referential' (legal values come
        from a referenced table.column or a folder listing), 'enum' (values
        enumerated in validation.csv), 'dtype' (type check only), or None (no
        actionable check).
        """
        if self.values:
            if self.folder or (self.ref_tbl and self.ref_col):
                return 'referential'
            return 'enum'
        if self.type_func:
            return 'dtype'
        return None

    def ref_pairs(self):
        """The (table, column) pairs this rule references, in order, skipping blank ones."""
        pairs = [(self.ref_tbl, self.ref_col), (self.ref_tbl2, self.ref_col2), (self.ref_tbl3, self.ref_col3)]
        return [(tbl, col) for tbl, col in pairs if tbl and col]

    def refs_str(self):
        """
        'TBL.col or TBL2.col [or TBL3.col]' for reference rules, the folder name
        for folder rules, else None.
        """
        if self.folder:
            return '{} folder'.format(self.folder)
        return ' or '.join('{}.{}'.format(tbl, col) for tbl, col in self.ref_pairs()) or None

    def rule_text(self):
        """Human-readable statement of the rule, for UIs and generated prompts."""
        kind = self.check_kind()
        if kind == 'referential':
            rule = 'values must exist in {}'.format(self.refs_str())
            if self.extra_values:
                rule += ' or be one of {}'.format(self.extra_values)
        elif kind == 'enum':
            rule = 'value must be one of {}'.format(self.values)
        elif kind == 'dtype':
            rule = 'values must parse as {}'.format(self.dtype)
        else:
            return 'no check defined'
        if not self.not_null:
            rule += ' (blank allowed)'
        return rule
