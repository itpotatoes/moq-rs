"""Private, offline-only report provenance. No policy input is produced here."""
from functools import cache

from i1.plan import truth


@cache
def private_masks():
    # §1.4 fixes the same seed and offset for every smoke run. Reproduce
    # the planner projection even in a report-only audit without a scorer.
    return tuple(tuple(row) for row in truth()[1])


def report_faults(records, run, viewer):
    """Check every arrival, including duplicates, unused records and tails."""
    masks = private_masks()
    for record in records:
        if not isinstance(record, dict):
            yield "report_identity"
            continue
        j = record.get("j")
        if (type(j) is not int or not 0 <= j < len(masks[viewer])
                or type(record.get("run")) is not int or record["run"] != run
                or type(record.get("viewer")) is not int or record["viewer"] != viewer):
            yield "report_identity"
        elif type(record.get("mask")) is not int or record["mask"] != masks[viewer][j]:
            yield "report_truth"


def projection_matches(journal, run):
    masks = private_masks()
    return (int(journal.run, 16) == run and
            all(p.truth == masks[p.viewer][p.index] for p in journal.pictures))
