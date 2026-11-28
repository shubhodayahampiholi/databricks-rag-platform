"""
Access-scope identity computation -- generic, not owned by any one
layer. Used today by silver, but the mechanism itself (deriving the
volume/directory/file hierarchy's scope identifiers from a path) isn't
silver-specific logic, which is why it lives here rather than in
silver/utils.

Deliberately produces only STABLE IDENTITY (which volume/directory/file
a document belongs to) -- never a resolved group or permission. Group
resolution against access_scope_mapping happens only at retrieval time,
against the current, live state of that table; nothing here is ever
stale, because nothing here is ever a permission.
"""
import re

from pyspark.sql import Column
from pyspark.sql import functions as F


def directory_scope_expr(source_path_col: Column, volume_root: str) -> Column:
    """The first path segment under the volume root -- e.g. "legal" for
    "<volume_root>/legal/contracts/doc.pdf", regardless of how deep the
    file itself is nested beyond that. NULL for a file sitting directly
    in the volume root (no subfolder, nothing to scope by).

    Matches volume_root as a substring, not anchored to the start of the
    path -- the path column may carry a scheme prefix (e.g. "dbfs:")
    that volume_root itself does not include."""
    pattern = re.escape(volume_root) + r"/([^/]+)/"
    extracted = F.regexp_extract(source_path_col, pattern, 1)
    return F.when(extracted == "", F.lit(None).cast("string")).otherwise(extracted)
