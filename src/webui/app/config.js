// Values that change how often the page talks to the controller and how
// much it asks for. Each is classified as in the project's researchable
// software guide; none has been measured against a large cluster.

// Interval between refreshes, in milliseconds. Default. #49 asks for "every
// few seconds"; 10 s is the interval the previous UI used. One refresh costs
// /state-summary (about 14 KB with 8 nodes) plus the /tasks pages below.
export const REFRESH_MS = 10000;

// The page marks its data stale when the last successful refresh is older
// than this many refresh intervals. Heuristic: two missed refreshes in a row
// are a fault worth showing, one can be a slow response.
export const STALE_AFTER_REFRESHES = 3;

// Tasks fetched per /tasks request. Parameter. 100 is the controller's own
// default (TASK_LIMIT in src/controller/constants.hpp); one page measured
// about 120 KB on the fleet, mostly status history.
export const TASK_PAGE_SIZE = 100;

// Most /tasks pages fetched per refresh. Parameter. /tasks lists running and
// finished tasks together, newest first, so a long-running task can sit
// behind many finished ones (on the fleet, the oldest of 28 running tasks
// was at position 138 of 1023). Paging stops as soon as every running task
// that /state-summary counts has been found; this cap bounds a refresh at
// about 1.2 MB, the size of /state, and the page says when it is reached.
export const TASK_PAGE_LIMIT = 10;

// How long one request may take before the refresh counts as failed, in
// milliseconds. Heuristic: well above the sub-second responses observed, and
// below REFRESH_MS so a hung request does not overlap the next refresh.
export const REQUEST_TIMEOUT_MS = 8000;
