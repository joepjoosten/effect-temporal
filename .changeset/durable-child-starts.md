---
"@effect-temporal/workflow": patch
---

Share discarded child starts across concurrent calls and resumed workflow passes. Detached children now survive parent closure. Duplicate deferred completions preserve the first result without waking the workflow again, and fresh workflow starts honor `followRuns: false`.
